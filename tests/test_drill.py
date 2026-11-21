"""End-to-end tests against a real PostgreSQL.

Requires ``TEST_DATABASE_URL`` (an admin connection able to CREATE ROLE and
CREATE DATABASE). The suite provisions a dedicated role and database, so run it
against a throwaway PostgreSQL instance:

    TEST_DATABASE_URL=postgresql://postgres@localhost/postgres pytest
"""

from __future__ import annotations

import datetime as dt
import importlib
import os
import re
import sys
import threading
import time

import psycopg
import pytest
from fastapi.testclient import TestClient

ADMIN_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(
    not ADMIN_URL, reason="TEST_DATABASE_URL not set; real-database tests skipped"
)

ROLE = "lock_drill_test"
PASSWORD = "lock_drill_test"
DB = "lock_drill_test"


def _provision() -> str:
    assert ADMIN_URL
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        try:
            conn.execute(f"CREATE ROLE {ROLE} LOGIN PASSWORD '{PASSWORD}'")
        except psycopg.errors.DuplicateObject:
            pass
        conn.execute(f"CREATE DATABASE {DB} OWNER {ROLE}")
        conn.execute(f"GRANT CREATE, USAGE ON SCHEMA public TO {ROLE}")
    return ADMIN_URL.replace("/postgres", f"/{DB}", 1)


@pytest.fixture(scope="session")
def database_url() -> str:
    return _provision()


@pytest.fixture()
def web(database_url, monkeypatch):
    """Fresh app + store, mimicking an application restart per test."""
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("BLOCK_CONFIRM_SECONDS", "5")
    monkeypatch.setenv("RELEASE_WAIT_SECONDS", "10")
    monkeypatch.setenv("REFUSED_WAIT_SECONDS", "1")
    # Long TTL by default so ordinary tests are never reaped mid-flight;
    # TTL-specific tests age their drill explicitly with _age_past_ttl().
    monkeypatch.setenv("DRILL_TTL_SECONDS", "300")
    monkeypatch.setenv("CLEANUP_INTERVAL_SECONDS", "0.2")
    # Drop every cached app module, then re-import so every ``import app.drill``
    # (including inside the waiter thread) resolves to the same fresh object.
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    import app.config  # noqa: F401
    import app.db  # noqa: F401
    import app.drill as drill_mod
    import app.main as main_mod

    client = TestClient(main_mod.app)
    with client:
        # Expose the live module so tests can set its waiter hooks; importing
        # ``app.drill`` at module level would bind a pre-reload stale object.
        yield client, drill_mod
    drill_mod.store.shutdown()


def _start(client) -> str:
    res = client.post("/drill/start", follow_redirects=False)
    assert res.status_code == 303, res.text
    return res.headers["location"].rsplit("/", 1)[-1]


def _state(client, drill_id: str) -> dict:
    return client.get(f"/api/state?drill_id={drill_id}").json()["drill"]


def _token(client, drill_id: str) -> str:
    html = client.get(f"/drill/{drill_id}").text
    return re.search(r'name="token" value="([^"]+)"', html).group(1)


def _wait_status(store, drill_id: str, *statuses: str, timeout: float = 15.0) -> str:
    """Poll the in-memory store (no page visits) until the drill reaches one
    of ``statuses``; this also proves the background reaper works unattended."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        drill = store.get(drill_id)
        assert drill is not None
        last = drill.status
        if last in statuses:
            return last
        time.sleep(0.05)
    raise AssertionError(f"drill never reached {statuses}; last status={last}")


def _row_value() -> int:
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        return conn.execute(
            "SELECT value FROM lock_drill_row WHERE id = 1"
        ).fetchone()[0]


def _age_past_ttl(store, drill_id: str) -> None:
    """Push a drill's creation time beyond DRILL_TTL_SECONDS without the
    reaper noticing yet (used with a long-interval/stopped store)."""
    from app.config import settings

    drill = store.require(drill_id)
    drill.created_at = drill.created_at - dt.timedelta(
        seconds=settings.drill_ttl_seconds + 5
    )


def _post_in_thread(fn):
    """Run a blocking TestClient call in a background thread (the real
    release request blocks waiting for the waiter's COMMIT)."""
    holder: dict = {}

    def run():
        try:
            holder["response"] = fn()
        except BaseException as exc:  # pragma: no cover - surfaced below
            holder["error"] = exc

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, holder


def _wait_session_app(drill_id: str, prefix: str, timeout: float = 3.0) -> list:
    """Poll pg_stat_activity until a drill session whose application_name
    starts with ``prefix`` is observed (state views can lag by a tick)."""
    deadline = time.time() + timeout
    seen: list = []
    while time.time() < deadline:
        seen = _sessions(drill_id)
        if any(app.startswith(prefix) for _pid, app in seen):
            return seen
        time.sleep(0.05)
    return seen


def _wait_in_progress(store, drill_id: str, timeout: float = 5.0) -> None:
    drill = store.require(drill_id)
    deadline = time.time() + timeout
    while not drill.release_in_progress and time.time() < deadline:
        time.sleep(0.02)
    assert drill.release_in_progress is True


def _set_commit_gate(drill_mod) -> "threading.Event":
    """Install a gate on the live drill module that blocks the waiter's real
    COMMIT until set. Returns the event; callers ``set()`` it to let the
    verdict land. The waiter session stays alive (idle-in-transaction) the
    whole time, giving a deterministic post-TTL/pre-verdict window.

    The attribute is set on the exact module object the waiter thread
    imports (provided by the web fixture), so reload identity cannot break it.
    Reset by the fixture's fresh import on teardown.
    """
    gate = threading.Event()
    drill_mod.waiter_commit_gate = gate
    return gate


def _sessions(drill_id: str) -> list[tuple[str, str]]:
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        return [
            (row[0], row[1])
            for row in conn.execute(
                "SELECT application_name, state FROM pg_stat_activity "
                "WHERE pid <> pg_backend_pid() AND application_name LIKE %s",
                (f"%{drill_id}",),
            ).fetchall()
        ]


def test_blocking_relation_is_real_and_release_recovers(web):
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    snap = _state(client, drill_id)

    assert snap["status"] == "blocked"
    assert snap["blocking_confirmed"] is True
    holder_pid = snap["identity"]["holder"]["pid"]
    assert [b["pid"] for b in snap["blockers"]] == [holder_pid]
    assert snap["waiter"]["wait_event_type"] == "Lock"
    assert snap["waiter"]["state"] == "active"
    assert snap["holder"]["state"] == "idle in transaction"
    assert snap["identity"]["holder"]["backend_start"]
    assert snap["identity"]["waiter"]["backend_start"]
    assert snap["locks"]["holder"]

    before = snap["row"]["value"]
    res = client.post(
        f"/api/drills/{drill_id}/release", data={"token": _token(client, drill_id)}
    )
    assert res.status_code == 200
    body = res.json()
    release = body["release"]
    assert release["action"] == "terminate"
    assert release["terminated"] is True
    assert release["outcome"]["status"] == "committed"
    assert release["recovered"] is True
    assert release["observed_row"]["value"] == before + 1
    assert release["observed_row"]["value"] == release["outcome"]["value"]
    assert body["drill"]["status"] == "recovered"
    assert _sessions(drill_id) == []
    store.shutdown()


def test_stale_page_after_restart_cannot_touch_new_drill(web):
    client, drill_mod = web
    store = drill_mod.store
    old_id = _start(client)
    old_token = _token(client, old_id)

    # A restart forgets every in-memory drill; leftover sessions (if any) are
    # ended and the page token becomes useless.
    store.reset("simulated restart")
    new_id = _start(client)
    new_token = _token(client, new_id)
    assert new_id != old_id
    new_snap = _state(client, new_id)

    stale = client.post(f"/api/drills/{old_id}/release", data={"token": old_token})
    assert stale.status_code in (403, 410)
    assert stale.json()["ok"] is False

    # An old page's token cannot drive the new drill either.
    wrong = client.post(f"/api/drills/{new_id}/release", data={"token": old_token})
    assert wrong.status_code == 403
    assert wrong.json()["kind"] == "DrillTokenMismatch"

    after = _state(client, new_id)
    assert after["status"] == "blocked"
    assert after["identity"]["holder"]["pid"] == new_snap["identity"]["holder"]["pid"]
    assert (
        after["identity"]["holder"]["backend_start"]
        == new_snap["identity"]["holder"]["backend_start"]
    )
    assert after["identity"]["holder"]["application_name"].endswith(new_id)

    ok = client.post(f"/api/drills/{new_id}/release", data={"token": new_token})
    assert ok.status_code == 200
    assert ok.json()["release"]["recovered"] is True
    store.shutdown()


def test_ended_drill_page_cannot_release_new_session(web):
    client, drill_mod = web
    store = drill_mod.store
    first = _start(client)
    first_token = _token(client, first)
    assert (
        client.post(f"/api/drills/{first}/end", data={"token": first_token}).status_code
        == 200
    )

    second = _start(client)
    blocked = client.post(
        f"/api/drills/{second}/release", data={"token": first_token}
    )
    assert blocked.status_code == 403
    assert _state(client, second)["status"] == "blocked"

    again = client.post(f"/api/drills/{first}/release", data={"token": first_token})
    assert again.status_code == 409
    assert again.json()["kind"] == "DrillNotReleasable"
    store.shutdown()


def test_identity_mismatch_refuses_terminate_and_reports_not_recovered(web):
    """The holder is still alive and still blocking, but its session identity no
    longer matches the one recorded at start: the release must not terminate it,
    and the drill is not reported as recovered while the waiter is still stuck."""
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    snap = _state(client, drill_id)
    drill = store.require(drill_id)

    # Rename the holder session in PostgreSQL itself: pid and blocker edge are
    # unchanged, but application_name no longer matches the drill's identity.
    drill.holder_conn.execute("SET application_name = 'someone-else'")
    time.sleep(0.2)

    res = client.post(
        f"/api/drills/{drill_id}/release", data={"token": _token(client, drill_id)}
    )
    assert res.status_code == 200
    release = res.json()["release"]
    assert release["action"] == "refused"
    assert release["terminated"] is False
    assert release["recovered"] is False
    assert release["outcome"] is None
    assert "未终止任何会话" in release["verification"]
    assert "未恢复" in release["verification"]
    assert [b["pid"] for b in release["remaining_blockers"]] == [
        snap["identity"]["holder"]["pid"]
    ]
    # The holder session we do not own is untouched (it was renamed, so it is
    # looked up by pid).
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        renamed = conn.execute(
            "SELECT application_name, state FROM pg_stat_activity WHERE pid = %s",
            (snap["identity"]["holder"]["pid"],),
        ).fetchone()
    assert renamed is not None
    assert renamed[0] == "someone-else"
    assert renamed[1] == "idle in transaction"
    store.end(drill_id, None, "test cleanup")
    store.shutdown()


def test_successful_terminate_but_waiter_never_finishes_is_not_recovered(web, monkeypatch):
    """Guards against deciding recovery from pg_terminate_backend's return value.

    The terminate succeeds, but no commit result is observed within the window
    (simulated), so the verdict must be "not recovered"."""
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    drill = store.require(drill_id)

    # Simulate a waiter that cannot make progress: no result, event never set.
    with drill.lock:
        drill.waiter_outcome = None
    monkeypatch.setattr(drill.waiter_done, "wait", lambda timeout=None: False)

    res = client.post(
        f"/api/drills/{drill_id}/release", data={"token": _token(client, drill_id)}
    )
    release = res.json()["release"]
    assert release["terminated"] is True
    assert release["outcome"] is None
    assert release["recovered"] is False
    assert "未恢复" in release["verification"]
    assert "COMMIT" not in release["verification"] or "未提交成功" in release["verification"]
    store.end(drill_id, None, "test cleanup")
    store.shutdown()


def test_refused_but_update_had_committed_is_recovered_by_result(web):
    """If the holder is gone by the time release is submitted (session ended
    elsewhere), the blocked UPDATE can still commit. The verdict follows the
    real commit, even though nothing was terminated."""
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    snap = _state(client, drill_id)
    drill = store.require(drill_id)

    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = %s",
            (snap["identity"]["holder"]["pid"],),
        )
    # Wait until the waiter's real commit lands.
    deadline = time.time() + 5
    while drill.waiter_outcome is None and time.time() < deadline:
        time.sleep(0.05)

    # Move the recorded identity so the atomic precondition cannot match.
    with drill.lock:
        drill.holder_backend_start = drill.holder_backend_start.replace(
            year=drill.holder_backend_start.year - 1
        )
    res = client.post(
        f"/api/drills/{drill_id}/release", data={"token": _token(client, drill_id)}
    )
    release = res.json()["release"]
    assert release["action"] == "refused"
    assert release["terminated"] is False
    assert release["outcome"]["status"] == "committed"
    assert release["recovered"] is True
    assert "未终止任何会话" in release["verification"]
    store.shutdown()


def test_release_is_idempotent(web):
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    token = _token(client, drill_id)
    first = client.post(f"/api/drills/{drill_id}/release", data={"token": token})
    second = client.post(f"/api/drills/{drill_id}/release", data={"token": token})
    assert first.status_code == second.status_code == 200
    assert first.json()["release"] == second.json()["release"]
    assert _sessions(drill_id) == []
    store.shutdown()


# ---------------------------------------------------------------------------
# TTL / background reaper behavior
# ---------------------------------------------------------------------------


def test_expired_without_release_times_out_and_keeps_row_value(web):
    """After the TTL with no accepted release, the reaper terminates both
    sessions: the blocked UPDATE is rolled back and the drill row is unchanged."""
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    snap = _state(client, drill_id)
    assert snap["status"] == "blocked"
    value_before = snap["row"]["value"]

    # Age the round past the TTL, then let the background reaper run while
    # nobody visits the page: it must still end the round on its own.
    store.stop_reaper()
    _age_past_ttl(store, drill_id)
    # Still blocked and releasable before the reaper has scanned.
    pre = _state(client, drill_id)
    assert pre["status"] == "blocked"
    assert pre["can_release"] is True
    store.start_reaper()

    final = _wait_status(store, drill_id, "timed_out", timeout=15)
    assert final == "timed_out"

    drill = store.require(drill_id)
    assert drill.release_result is None
    assert drill.release_in_progress is False
    # Both PostgreSQL sessions confirmed gone.
    assert _sessions(drill_id) == []
    # The blocked UPDATE was rolled back, not committed.
    assert _row_value() == value_before
    # No active round remains, so a new round can start.
    assert store.active() is None

    # The original link shows "已超时" and release is refused (using the
    # round's real token, since terminal pages render no token form).
    page = client.get(f"/drill/{drill_id}")
    assert "已超时" in page.text
    refused = client.post(
        f"/api/drills/{drill_id}/release", data={"token": drill.token}
    )
    assert refused.status_code == 409
    assert refused.json()["kind"] == "DrillNotReleasable"
    # End is refused as well.
    end_res = client.post(
        f"/api/drills/{drill_id}/end", data={"token": drill.token}
    )
    assert end_res.status_code == 409

    # And a fresh round starts cleanly afterwards.
    next_id = _start(client)
    assert next_id != drill_id
    assert _state(client, next_id)["status"] == "blocked"
    store.shutdown()


def test_expired_but_not_yet_reaped_still_shows_blocked_and_releasable(web):
    """Between the TTL instant and the next reaper tick, the original link
    still shows the round as blocked and release stays available."""
    client, drill_mod = web
    store = drill_mod.store
    # Pause the background reaper: expiry must not flip the state on its own.
    store.stop_reaper()
    drill_id = _start(client)
    _state(client, drill_id)
    _age_past_ttl(store, drill_id)

    snap = _state(client, drill_id)
    assert snap["status"] == "blocked"
    assert snap["can_release"] is True
    assert snap["is_timed_out"] is False

    # A manual scan now ends it as timed out (termination may need a retry).
    deadline = time.time() + 5
    while store.require(drill_id).status != "timed_out" and time.time() < deadline:
        store.cleanup_expired()
        time.sleep(0.05)
    assert store.require(drill_id).status == "timed_out"
    store.shutdown()


def test_reaper_retries_while_sessions_not_confirmed_exited(web, monkeypatch):
    """If PostgreSQL has not yet confirmed both sessions exited, the round
    stays 'cleaning' and the reaper keeps retrying on later ticks."""
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    store.stop_reaper()
    _age_past_ttl(store, drill_id)

    real_gone = store._sessions_gone
    attempts = {"n": 0}

    def flaky_gone(admin, drill):
        attempts["n"] += 1
        if attempts["n"] < 3:
            return False  # PostgreSQL has not confirmed exit yet
        return real_gone(admin, drill)

    monkeypatch.setattr(store, "_sessions_gone", flaky_gone)

    store.cleanup_expired()
    assert store.require(drill_id).status == "cleaning"
    # New rounds are rejected with the 清理中 message while cleaning.
    blocked = client.post("/drill/start", follow_redirects=False)
    assert blocked.status_code == 409
    assert "清理中" in blocked.text

    # Later ticks retry and eventually finalise the timeout.
    store.cleanup_expired()
    store.cleanup_expired()
    assert store.require(drill_id).status == "timed_out"
    assert _sessions(drill_id) == []
    assert attempts["n"] >= 3
    store.shutdown()


def test_release_accepted_before_ttl_keeps_waiting_for_real_verdict(web):
    """A release accepted before expiry is never interrupted by the reaper:
    the original request returns the real verdict, and the same verdict is
    preserved on the original link."""
    client, drill_mod = web
    store = drill_mod.store
    # Hold the real COMMIT until we explicitly release the gate, so the
    # post-TTL/pre-verdict window is fully deterministic.
    gate = _set_commit_gate(drill_mod)
    drill_id = _start(client)
    token = _token(client, drill_id)
    store.stop_reaper()
    _age_past_ttl(store, drill_id)

    # Prove the reaper never terminates sessions while a release is in flight.
    terminate_calls: list = []
    original_terminate = store._terminate_drill_sessions

    def probe(admin, drill):
        if drill.release_in_progress:
            terminate_calls.append(drill.status)
        return original_terminate(admin, drill)

    store._terminate_drill_sessions = probe

    # The release runs in the background via the same store method the HTTP
    # route calls. We avoid TestClient here on purpose: its portal serializes
    # requests, which would queue the "other browser" start request behind the
    # blocking release instead of running them concurrently.
    thread, holder = _post_in_thread(
        lambda: store.release(drill_id, token)
    )
    _wait_in_progress(store, drill_id)

    # Reaper sees the TTL exceeded while a release is in flight: it must move
    # the round to cleaning but MUST NOT itself terminate any session. The
    # release's own atomic SQL terminates the holder; the waiter (whose real
    # COMMIT we gate) must still be alive and idle-in-transaction.
    store.cleanup_expired()
    drill = store.require(drill_id)
    assert drill.status == "cleaning"
    # The release's own atomic SQL terminates the holder; the waiter (whose
    # real COMMIT we gate) must still be alive and idle-in-transaction.
    sessions = _wait_session_app(drill_id, "lockdrill:drill:wait:")
    app_names = [app for app, _state in sessions]
    assert any(app.startswith("lockdrill:drill:wait:") for app in app_names)
    assert drill.release_result is None
    assert terminate_calls == []  # reaper never terminated anything

    # A new round is refused while the verdict is still pending.
    blocked = client.post("/drill/start", follow_redirects=False)
    assert blocked.status_code == 409
    assert "清理中" in blocked.text

    # The release thread is still blocked on the gated real COMMIT.
    assert thread.is_alive() is True
    gate.set()

    thread.join(timeout=15)
    assert thread.is_alive() is False
    assert "error" not in holder
    # store.release() returns the verdict dict directly (the HTTP route wraps
    # it in a JSON envelope, but the verdict content is identical).
    release = holder["response"]
    assert release["terminated"] is True
    assert release["outcome"]["status"] == "committed"
    assert release["recovered"] is True

    # Final state follows the real commit verdict; the stored release result
    # is the very one returned to the original request.
    final = _wait_status(store, drill_id, "recovered", "not_recovered")
    assert final == "recovered"
    assert drill.release_result == release
    assert _sessions(drill_id) == []

    # Repeating the release on the original link returns the same verdict
    # (idempotent) and never terminates anything again.
    again = client.post(f"/api/drills/{drill_id}/release", data={"token": token})
    assert again.status_code == 200
    assert again.json()["release"] == release

    # Original link still renders the same verdict.
    page = client.get(f"/drill/{drill_id}")
    assert "已恢复" in page.text
    store.shutdown()


def test_delayed_commit_after_ttl_shows_cleaning_and_rejects_new_round(web):
    """The blocked UPDATE's real COMMIT is delayed past the TTL (gated) but
    stays inside RELEASE_WAIT_SECONDS. During that window another browser must
    see '清理中' and be refused when starting a new round; after the real
    commit lands, the original verdict is kept and a new round may start."""
    client, drill_mod = web
    store = drill_mod.store
    gate = _set_commit_gate(drill_mod)
    drill_id = _start(client)
    token = _token(client, drill_id)
    store.stop_reaper()
    _age_past_ttl(store, drill_id)

    # Same store method the HTTP route uses, run in a thread so the portal
    # stays free for the "other browser" start request below.
    thread, holder = _post_in_thread(
        lambda: store.release(drill_id, token)
    )
    _wait_in_progress(store, drill_id)

    # Reaper promotes to cleaning while the gated real COMMIT is pending.
    store.cleanup_expired()
    drill = store.require(drill_id)
    assert drill.status == "cleaning"

    # Another browser tries to start a new round before the commit completes:
    # it must see 清理中 and be refused (real HTTP route).
    assert store.occupied_round() is drill
    # Opening the original link during the window renders "清理中".
    original_page = client.get(f"/drill/{drill_id}")
    assert "清理中" in original_page.text
    blocked = client.post("/drill/start", follow_redirects=False)
    assert blocked.status_code == 409
    assert "清理中" in blocked.text
    api = client.get("/api/state?drill_id=" + drill_id).json()["drill"]
    assert api["is_cleaning"] is True
    assert api["can_release"] is False

    # The release thread is still waiting for the gated real COMMIT.
    assert thread.is_alive() is True
    gate.set()

    thread.join(timeout=15)
    assert thread.is_alive() is False
    assert "error" not in holder
    release = holder["response"]
    assert release["outcome"]["status"] == "committed"
    assert release["recovered"] is True

    final = _wait_status(store, drill_id, "recovered", "not_recovered")
    assert final == "recovered"
    assert drill.release_result == release
    assert _sessions(drill_id) == []
    # After both sessions confirmed exited, a new round is allowed.
    new_id = _start(client)
    assert _state(client, new_id)["status"] == "blocked"
    store.shutdown()


def test_cleaning_window_blocks_new_round_start(web):
    """Directly drive the cleaning state: starting another round while the
    expired round is cleaning must be refused until both sessions exit."""
    client, drill_mod = web
    store = drill_mod.store
    drill_id = _start(client)
    drill = store.require(drill_id)
    store.stop_reaper()
    _age_past_ttl(store, drill_id)

    # First scan promotes to cleaning and terminates sessions; make the
    # "confirmed gone" observation fail once to keep it in cleaning.
    real_gone = store._sessions_gone
    store._sessions_gone = lambda admin, drill: False
    try:
        store.cleanup_expired()
        assert store.require(drill_id).status == "cleaning"

        blocked = client.post("/drill/start", follow_redirects=False)
        assert blocked.status_code == 409
        assert "清理中" in blocked.text

        api = client.get("/api/state?drill_id=" + drill_id).json()["drill"]
        assert api["is_cleaning"] is True
        assert api["can_release"] is False
        # Release/end are refused during cleaning too.
        rel = client.post(
            f"/api/drills/{drill_id}/release",
            data={"token": drill.token},
        )
        assert rel.status_code == 409
        assert "清理中" in rel.json()["error"]
    finally:
        store._sessions_gone = real_gone

    store.cleanup_expired()
    assert store.require(drill_id).status == "timed_out"
    # Only now may a new round start.
    new_id = _start(client)
    assert _state(client, new_id)["status"] == "blocked"
    store.shutdown()


def test_active_round_blocks_starting_a_new_round(web):
    """A new round cannot be started while one is still active; the user must
    end or release the current round first."""
    client, drill_mod = web
    store = drill_mod.store
    first = _start(client)
    blocked = client.post("/drill/start", follow_redirects=False)
    assert blocked.status_code == 409
    assert first in blocked.text or "进行中" in blocked.text

    # Ending it frees the slot.
    client.post(f"/api/drills/{first}/end", data={"token": _token(client, first)})
    second = _start(client)
    assert second != first
    store.shutdown()
