# PostgreSQL 行锁演练台

值班演练页：当一个 `UPDATE` 被 PostgreSQL 行锁挂住时，从网页上找出**真实**的持锁者，
并只解除本演练造成的这一次阻塞。

## 功能

- **真实数据库会话**：每轮演练在 PostgreSQL 中创建两个连接
  - 持锁会话：`BEGIN` 后执行 `SELECT ... FOR UPDATE` 锁住演练行（`idle in transaction`）；
  - 受阻更新：另一连接执行 `UPDATE lock_drill_row …`，被行锁挂住。
- **页面展示**：两端 PID、`backend_start`（会话启动时间）、事务开始时间、当前状态、
  `wait_event_type/wait_event`、`pg_blocking_pids()` 给出的**实际阻塞者**、
  双方持有的锁及阻塞关系明细表。
- **安全解除**
  - 只在「当前演练状态为 blocked，且数据库刚确认 `holder_pid ∈ pg_blocking_pids(waiter_pid)`」
    时开放按钮；
  - 提交时用**单条 SQL**（`_TERMINATE_IF_STILL_BLOCKING_SQL`）原子地复核
    「原会话仍存活（pid + backend_start + 记录中的 application_name）且仍阻塞原更新」，
    复核通过才 `pg_terminate_backend`，因此 pid 复用、会话改名、阻塞关系变化都不会误杀。
  - 页面令牌与轮次一一对应：旧页面（会话结束、服务重启、开始新一轮后）提交会被
    403/410 拒绝，绝不会关闭新会话。
- **以真实结果判定**：解锁后等待受阻连接真实执行 `COMMIT`；判定只看
  `UPDATE ... RETURNING` + `COMMIT` 的结果，并用独立连接复核行值。
  - 终止失败、命令返回成功但 `COMMIT` 未完成、或仍存在其他阻塞者时，判定为
    **未恢复**，并列出当前阻塞者。
  - 重复提交返回同一判定，不会再次终止任何会话。
- **到期自动处理（无人访问也生效）**：后台 reaper 线程按
  `CLEANUP_INTERVAL_SECONDS` 节奏扫描，超过 `DRILL_TTL_SECONDS` 的轮次无需任何
  页面访问即被自动处理。
  - **到期前未受理解除**：先终止受阻更新会话（等待中的 `UPDATE` 被回滚，演练行
    值保持不变），再终止持锁会话；轮次进入 `timed_out`（页面显示「已超时」），
    原链接再请求解除/结束一律被拒绝。
  - **到期前解除已受理**：reaper 不会打断它，轮次转为 `cleaning`（清理中）继续
    等待受阻更新的真实 `COMMIT`；最终判定由原请求返回，原链接保留同一判定
    （重复提交幂等）。
  - **清理中**：终止是异步的，PostgreSQL 尚未确认两个会话都退出前，页面与接口
    显示「清理中」，reaper 持续重试；期间开始新一轮会被拒绝（HTTP 409）。只有
    确认两会话退出后才允许开新轮。
  - 清理终止顺序为「先受阻会话、后持锁会话」，避免锁先释放导致等待中的
    `UPDATE` 抢锁提交而改动演练行。
- **开轮约束**：存在进行中或清理中的轮次时，「开始新一轮演练」返回 409
  （清理中带「清理中」提示），不再静默结束上一轮。
- **清理**：`结束本轮演练`、服务关闭都会按身份三元组终止本演练的两个会话；
  启动时清理上一进程遗留的 `lockdrill:drill:*` 会话。

## 运行（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

`docker compose` 会启动 PostgreSQL 16 与 Web 应用。Web 服务固定单 worker，
因为演练会话与页面令牌保存在进程内（会话本身在 PostgreSQL 中）。

## 本地运行

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export DATABASE_URL=postgresql://drill:drill@localhost:5432/drill
uvicorn app.main:app --port 8000
```

## 配置

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://drill:drill@localhost:5432/drill` | 应用连接串 |
| `DRILL_SESSION_PREFIX` | `lockdrill` | 会话 `application_name` 前缀 |
| `BLOCK_CONFIRM_SECONDS` | `5` | 等待数据库确认阻塞关系的时间 |
| `RELEASE_WAIT_SECONDS` | `10` | 终止后等待受阻更新真实结束的时间 |
| `REFUSED_WAIT_SECONDS` | `2` | 未终止时等待其自行结束的时间 |
| `DRILL_TTL_SECONDS` | `1800` | 超时自动结束的演练时长 |
| `CLEANUP_INTERVAL_SECONDS` | `1` | 后台 reaper 扫描到期轮次的间隔（秒） |
| `DB_CONNECT_TIMEOUT` | `5` | 连接超时（秒） |

> 注意：生产库上使用 `pg_terminate_backend` 需要相应权限；演练请使用专用数据库/角色。

## 测试

测试需要真实 PostgreSQL（会创建 `lock_drill_test` 角色与数据库，请指向一次性实例）：

```bash
TEST_DATABASE_URL=postgresql://postgres@localhost/postgres pytest -q
```

覆盖：真实阻塞关系、正常解锁恢复、服务重启后的旧页面、结束演练后的旧页面、
会话身份被篡改（拒绝终止且不释放锁）、终止成功但无提交结果（判未恢复）、
旧会话已消失但更新已提交（按真实结果判恢复）、重复解锁幂等；
以及到期自动超时（无人访问、行值不变、原链接显示「已超时」并拒绝再解除）、
到期后清理中重试与开轮拒绝、解除受理跨 TTL 时保留真实判定、
受阻提交延后跨 TTL 期间的「清理中」拒绝、进行中轮次拒绝开新轮。

## 接口

- `GET /`、`POST /drill/start`、`GET /drill/{id}`
- `POST /drill/{id}/release`、`POST /drill/{id}/end`（表单，含 `token`）
- `GET /api/state`、`GET /api/drills/{id}`、`POST /api/drills/{id}/release|end`（JSON）
- `GET /healthz`
