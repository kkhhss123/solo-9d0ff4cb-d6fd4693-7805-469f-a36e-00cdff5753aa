# 交付报告：Redis Cluster 扩槽迁槽双节点演练

- 交付日期：2026-12-04（在 2026-12-03 初版上追加“槽位存档与回档”能力）
- 分支：`main`（工作区改动，未提交 git commit；见文末“交付核对”）
- 形态：FastAPI 单服务 + Docker Compose；进程内模拟两个逻辑节点，各持一个 SQLite 库存
- 入口：`docker compose up --build` 后访问 <http://localhost:8000/docs>

> 本次增量（值班回档）：新增每槽一份的**同点存档**与一键**回档** API；回档在写入报错或
> 服务重启后进入**待恢复**，暂停该槽写入、清点只显示待恢复，故障解除后用原存档续作；
> 其他槽与既有流水不受影响。下文第 1.7~1.9 节为新增设计，第 3 节为本次实测结果。

---

## 1. 需求对照与实现概览

| 需求（原话要点） | 实现位置 | 状态 |
|---|---|---|
| FastAPI 双节点演练，两节点各一个 SQLite 库存放已归槽样例键 | `app/storage.py::NodeStore`（`node-a.sqlite3` / `node-b.sqlite3`，表 `keys`）；`app/seed.py` 21 个样例键、17 个槽 | 已完成 |
| 复制与删源可分步操作 | `POST /api/migration/replicate`、`POST /api/migration/delete-source`；另有整槽批量端点 | 已完成 |
| 目标端有键才能删源 | `Drill.delete_source_key` 守卫：目标缺失 → `409 target_key_missing`，源键不动并记审计；可选 `require_value_match` 校验 sha256 | 已完成并测试 |
| 清点每槽“只在源 / 只在目标 / 两边都有”三份名单，须同一时点 | `GET /api/inventory`、`GET /api/inventory/slots/{slot}`；`Drill.inventory` + `PairSnapshot`（全局锁 + ATTACH 双库单读事务 + `snapshot_id/cluster_version`） | 已完成并并发测试 |
| 没法核实的槽标待查，其余槽照常返回 | 故障注入 `POST /api/drill/faults`（单槽/整节点）；待查槽 `status=pending_check`、名单 `null`、带 `reason`；逐槽 catch，其他槽正常 | 已完成并测试 |
| 值班回档：每槽一份同点存档，读不全保留原存档 | `POST /api/slots/{slot}/archives`；`PairSnapshot` 同点读两端键值+台账，写 `slot_archives`（按 slot 主键 UPSERT）；读故障/SQLite 错误 → 503 且不覆盖旧存档 | 已完成并测试 |
| 回档用存档替换两端库存与迁移阶段、清掉新增键、保留其他槽与流水 | `POST /api/slots/{slot}/rollback`；逐端单事务 `replace_slot_keys`、台账 `replace_slot_registry`；只动该槽，事件流水全保留 | 已完成并测试 |
| 成功递增版本并记回档流水 | 两端+台账全部成功后 `bump_version` + 事件 `slot_rollback=completed`（含 archive_id、resumed、replaced） | 已完成并测试 |
| 写入报错/重启后清点只显示完整前态、回档结果或待恢复 | 作业持久化在 `rollback_jobs`；中断槽 `status=pending_recovery`、名单 `null`；重启后从 control 库恢复 | 已完成并真实重启实测 |
| 待恢复时暂停该槽写入，故障解除用原存档续作，其他槽照常 | 服务层 `_guard_slot_writable_locked` → 409 `slot_rollback_pending`；重入回档按阶段跳过已完成端；新增 `block_write` 故障模式 | 已完成并测试 |
| Docker Compose 启动，/docs 试跑 | `Dockerfile`、`docker-compose.yml`（端口 8000、命名卷、healthcheck）；`/docs` 实测 200，新增 7 个回档路径 | 已完成（本沙箱无 Docker 守护进程，未实际构建，见第 4 节） |
| 自测“复制后未删源” | `tests/test_flow.py::test_replicate_without_delete_leaves_key_on_source` + smoke 第 3 组 | 已自测通过 |
| 清点与迁槽交错 | `tests/test_interleaving.py`（真实 uvicorn + 多线程读者 + 迁移者）、`tests/test_inventory.py::test_snapshot_is_linearizable_against_mutation` | 已自测通过 |
| 写清实现、实测结果、未完成项 | 本文件 + `README.md` | 已完成 |

### 1.1 代码结构

```
/workspace
├── Dockerfile                 # python:3.12-slim，装 requirements，uvicorn:8000，healthcheck
├── docker-compose.yml         # 单服务 slot-migration-drill + 命名卷 drill-data
├── requirements.txt           # fastapi 0.115.6 / uvicorn[standard] 0.34.0 / pydantic 2.10.4
├── requirements-dev.txt       # 再加 pytest / httpx / PyYAML
├── pytest.ini / ruff.toml / .gitignore / .dockerignore
├── README.md                  # 使用指南与 curl 流程
├── DELIVERY.md                # 本报告
├── app/
│   ├── config.py              # 数据目录（DRILL_DATA_DIR）、节点角色常量
│   ├── redis_slots.py         # Redis CRC16 + hash tag + key_slot（与 Redis 算法对齐）
│   ├── storage.py             # NodeStore（节点库存，含原子 replace_slot_keys 与读写故障开关）、
│   │                          # PairSnapshot（跨库同点读事务）、
│   │                          # ControlStore（版本/槽登记/事件 + slot_archives/rollback_jobs）、StoreUnavailable
│   ├── seed.py                 # 21 个样例键（hash-tag 键组 + 普通业务键 + 运维键）
│   ├── models.py               # Pydantic 模型与 OpenAPI schema（含存档/回档/三态清点，中文说明）
│   ├── services.py           # Drill 编排门面：复制/守卫删源/整槽/存档/回档续作/清点/故障/总览
│   └── main.py                # create_app 工厂、lifespan 播种、21 个 OpenAPI 路径、/ 清点面板
├── scripts/
│   ├── smoke.py               # 纯标准库端到端冒烟（46 项断言，含存档/回档/中断续作，可独立运行）
│   └── smoke.sh               # 等健康检查后调用 smoke.py
└── tests/                     # 42 个 pytest 用例（含真实 uvicorn 并发交错、回档重启续作、smoke 子进程）
```

### 1.2 槽位与样例数据

- `app/redis_slots.py` 实现 Redis `src/crc16.c` 同款 CRC16（多项式 `0x1021`、初值 0），
  支持 `{hash tag}`：`CRC16(tag或整key) % 16384`。
- 算法向量核对：`crc16(b"123456789") == 0x31C3`；公开键位 `KEYSLOT foo=12182`、
  `hello=866`、`bar=5061` 均一致。
- 种子 21 键分布在 **17 个槽**。其中 `order:{batch-001}:{meta,items,payment,shipping}`
  4 键共享 tag，全部落在槽 **4877**，是整槽演练的主线；
  `order:{batch-002}:*` 落另一槽；其余购物车/会话/缓存/限流/排行榜/锁/配置/队列/统计键散列多槽。
- 初始状态：21 键全部只在源节点 `node-a.sqlite3`；`node-b.sqlite3` 为空；
  `control.sqlite3` 记录槽登记（`source_owned`）与单调版本 `cluster_version=0`。

### 1.3 迁槽操作语义

- **复制** `replicate_key`：从 node-a 读键 → 原样写入 node-b（值字符串 + sha256），
  源端一行不动；目标已存在且校验和相同则返回 `already_replicated`（幂等）；
  首次复制把槽台账置为 `migrating` 并递增 `cluster_version`、写事件。
- **删源** `delete_source_key`：
  1. 源键不存在 → `404 source_key_missing`；
  2. 目标无键 → **`409 target_key_missing`**，不删除、写 `blocked_target_missing` 事件；
  3. `require_value_match=true` 且两端 sha256 不一致 → `409 target_value_mismatch`；
  4. 通过守卫后删源、版本 +1；若该槽源端已无键，台账置 `target_owned` 并记 `cutover_at`。
- **整槽**端点逐键复用上述单键逻辑（RLock 可重入）：整槽删源把被守卫拦下的键
  汇总到 `blocked:[{key,reason,message}]`，已删的进 `succeeded`，不会因一个键未复制而中断。
- 每次操作都写 `events` 流水（动作、结果、版本、槽、键、明细 JSON），
  `GET /api/audit/events` 可按槽/键回看，供值班审计。

### 1.4 “三份名单同一时点”的保证

这是本演练的核心正确性点，采用三层机制：

1. **单一进程内的全局线性化锁** `Drill.lock`（`threading.RLock`）：
   所有写步骤（复制/删源/整槽/复位/补键/故障切换）与每一次清点都持同一把锁。
   清点从读取两边数据到分类出三份名单全程持锁，迁槽步骤不可能在中途插入，
   因此一份快照内的三份名单必然对应同一个已提交时点。
2. **跨库单读事务** `PairSnapshot`：清点时新开一条 SQLite 连接，
   `ATTACH DATABASE node-a.sqlite3 AS main`（主库）与 `node-b.sqlite3 AS node_b`，
   `isolation_level=None` 下显式 `BEGIN`，在同一读事务内读取同槽两边的 `keys` 表，
   读完 `COMMIT`；节点库启用 WAL、`busy_timeout=15s`。
3. **时点元数据**：信封返回 `snapshot_id`（uuid）、`taken_at`（UTC 毫秒）、
   `cluster_version`（仅随键数据变更单调递增）与 `consistency` 说明，可在日志/测试中核对。

分类规则按键集合运算：`source_only = A - B`、`target_only = B - A`、`both = A ∩ B`，
并回传计数与每条键的值/sha256/更新时间。阶段 `phase` 由两边实际存在数推导
（`source_owned / migrating / target_owned / empty`），不依赖可能滞后的台账状态。

并发正确性另有专门的确定性测试：在快照构建中注入 0.4s 延时，验证持锁快照期间
复制线程被阻塞、且快照看到的是复制前的 `source_only` 时点；真实 HTTP 交错压测见第 3 节。

### 1.5 “待查”槽语义

- 演练控制台可注入两类不可核实故障：
  - `POST /api/drill/faults {"scope":"slot","slot":N,"node":"node-b","mode":"block_read"}`：
    某节点某槽读被模拟阻断；
  - `{"scope":"node","node":"node-a","mode":"block_read"}`：整节点读故障。
- 清点构建每个槽前检查故障开关；读库抛出 `sqlite3.Error` 也会被逐槽捕获。
- 命中不可核实的槽：`status="pending_check"`、`reason` 说明来源、
  `counts/source_only/target_only/both` 一律为 **`null`**（区分“核实为空 `[]`”与“无法核实”）。
- 故障按槽/按节点隔离，`/api/inventory` 一次响应中其余槽仍是 `ok` 且名单完整；
  `GET /api/inventory/slots/{N}` 同样返回待查。`DELETE /api/drill/faults` 全量解除。
- 故障注入与解除也进审计流水；故障状态仅存于运行进程（复位会清除），不污染库存数据。

### 1.6 容器与试用面

- `Dockerfile`：`python:3.12-slim`，先拷 `requirements.txt` 装依赖以利用层缓存，
  再拷 `app/`、`scripts/`；`ENV DRILL_DATA_DIR=/app/data`；
  `HEALTHCHECK` 用标准库 urllib 打 `/health`；CMD 为单 worker uvicorn 监听 8000。
- `docker-compose.yml`：服务 `slot-migration-drill`，端口 `8000:8000`，
  命名卷 `redis-slot-drill-data:/app/data`，`restart: unless-stopped`。
- `/docs` 为 FastAPI 自带 Swagger UI（21 个路径、5 个中文标签分组、请求体 schema 齐全）；
  `/` 是一个零外部依赖的原生 JS 清点面板：卡片显示双节点键数/版本/故障数，
  每槽三列展示三份名单，待查槽红色卡片、待恢复槽琥珀色卡片，并有“整槽复制/整槽删源/
  建立存档/回档/注入待查/注入写入故障/解除/复位”按钮，每 15s 静默刷新。

### 1.7 槽位存档（每槽一份、同点、读不全保留原档）

- 端点：`POST /api/slots/{slot}/archives`（建/覆盖）、`GET /api/slots/archives`（摘要）、
  `GET /api/slots/{slot}/archives`（详情）、`DELETE /api/slots/{slot}/archives`。
- 存档内容：`PairSnapshot` 在**同一读事务**读取该槽源端、目标端的**完整键行**
  （key/slot/value/sha256/origin/时间戳）+ `slot_registry` 台账整行 + 当时 `cluster_version`，
  序列化后写入 control 库新表 `slot_archives`，以 `slot` 为主键 UPSERT，
  因此**每槽始终只保留一份**，重复建立即覆盖（返回新的 `archive_id`）。
- **任一端读不全就保留原存档**：存档前先按清点同款逻辑检查读故障开关，读事务内再捕获
  `sqlite3.Error/StoreUnavailable`；任一失败都直接返回 503 `archive_read_incomplete`，
  不触碰 `slot_archives`，并写一条 `slot_archive=blocked_unreadable` 审计事件。
- 静态路由 `/api/slots/archives`、`/api/slots/rollback-state` 显式声明在参数路由
  `/api/slots/{slot}` 之前，避免被槽位参数吞掉（已实测 200/404 行为正确）。

### 1.8 回档与待恢复（可中断、可续作、重启不丢）

- 端点：`POST /api/slots/{slot}/rollback`（首次回档/待恢复续作同一入口）、
  `GET /api/slots/rollback-state`、`GET /api/slots/{slot}/rollback-state`。
- 回档进度持久化在新表 `rollback_jobs`（与存档同库 `control.sqlite3`），阶段机：
  `not_started → source_restored → target_restored → completed`，每行带 `last_error`、
  `created_at/updated_at/finished_at` 与所用 `archive_id`。
- 每个节点的库存替换由 `NodeStore.replace_slot_keys` 在**显式单事务**内完成
  （`DELETE 该槽全部旧行 → 按存档逐行 INSERT → COMMIT`，异常 `ROLLBACK`）：
  - 清掉了存档之后新增/变动的该槽键，写回存档键值；
  - 事务范围只含该槽，**其他槽的键不在事务内、保持不动**；
  - 已用 SQLite 触发器注入真实 `RAISE(ABORT)` 验证：COMMIT 前失败时 DELETE 一并回滚、
    无半写入、连接不残留事务（见第 3.5 节）。
- 两端替换成功后用存档整行 `replace_slot_registry` 回退槽位台账（`state`、
  `migration_started_at`、`cutover_at` 一并回到存档时点；存档时无登记则删除登记行）。
- 只有以上全部成功才 `bump_version` 并写 `slot_rollback=completed` 流水；
  既有 `events` 从不删除。同一存档不自动重放（409 `rollback_already_completed`），
  重新存档（新 `archive_id`）后可开启新一轮回档。
- **中断语义**：任一端写入抛 `StoreUnavailable`（演练写入故障）或 `sqlite3.Error` 时，
  当前阶段事务回滚、作业置 `pending_recovery` 并记录 `last_error`，接口返回 503
  `rollback_interrupted`。已完成的端保持替换后状态，未开始的端保持原状。
- **重启续作**：存档与作业都在磁盘台账库，内存里的故障开关重启后自然消失；
  新进程 `Drill` 初始化后清点即从库中读回 `pending_recovery`。重入回档接口时
  `resumed=true`，按持久化 `phase` 跳过已完成端（返回 `skipped:true`），只补做剩余阶段。
- **写入暂停**：`replicate/delete_source/整槽/补键` 入口统一经过
  `_guard_slot_writable_locked`，该槽存在 `pending_recovery` 作业时一律 409
  `slot_rollback_pending`（响应带 `resume_url`）；其他槽校验不涉及该作业，照常读写。

### 1.9 清点三态与写入故障模式

- 清点 `status` 由两态扩为三态：`ok` / `pending_check`（无法核实）/
  `pending_recovery`（回档中断待恢复）。待恢复槽不返回可能处于半程的三份名单
  （`null`），但在 `rollback` 字段回传作业视图（阶段、archive_id、last_error）。
- 故障注入新增 `mode:"block_write"`（单槽或整节点），与既有 `block_read` 并列；
  `NodeStore` 增加 `node_write_fault/slot_write_faults` 开关，`put_key/delete_key/
  replace_slot_keys` 写入前校验，命中即抛 `StoreUnavailable`；`clear` 与复位同时清理
  读写两类故障。`/api/overview` 的节点状态回传两组故障字段。

---

## 2. 如何复现

```bash
# 方式 A：Docker Compose（交付目标方式；本报告环境未装 Docker，见第 4 节）
docker compose up --build
# 浏览器打开 http://localhost:8000/docs

# 方式 B：本地虚拟环境（本次实测使用的方式，Python 3.11.2）
python3 -m venv /tmp/drill-venv                 # 本机 ensurepip 缺失，
/tmp/drill-venv/bin/python /tmp/pip-bootstrap/get-pip.py   # 先用 get-pip 引导 pip
/tmp/drill-venv/bin/python -m pip install -r requirements-dev.txt
DRILL_DATA_DIR=/tmp/drill-final-data \
  /tmp/drill-venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8000

# 另开终端：
bash scripts/smoke.sh                           # 46 项端到端断言（含回档/中断续作）
/tmp/drill-venv/bin/python -m pytest tests/ -v    # 42 个测试
/tmp/drill-venv/bin/ruff check app tests scripts/smoke.py
```

---

## 3. 实测结果（均为本机真实执行输出）

### 3.1 自动化测试：42/42 通过（原 27 个全部保留，新增 15 个回档用例）

命令：`/tmp/drill-venv/bin/python -m pytest tests/ -q`（工作目录 `/workspace`）

```
tests/test_redis_slots.py ........                                       7 passed
tests/test_flow.py ...........                                          11 passed
tests/test_inventory.py ......                                          6 passed
tests/test_interleaving.py ..                                           2 passed
tests/test_rollback.py ...............                                 15 passed
tests/test_smoke_script.py .                                             1 passed
======================= 42 passed, 3 warnings in 13.02s ========================
```

- 3 个 warning 均为 starlette/websockets 在 TestClient 与 uvicorn 测试线程下的
  弃用提示（anyio BlockingPortal、websockets.legacy），与本应用逻辑无关。
- 原有 27 个用例在改造后**零修改通过**（仅 smoke 子进程断言追加两行新场景文案），
  说明新增存档/回档与写入故障开关没有破坏既有迁移、守卫、待查与并发语义。
- 新增 `tests/test_rollback.py`（15 个）覆盖：
  - `test_archive_captures_same_point_state_and_is_one_per_slot`：同点存档两端键数/台账正确，
    重复建立按 slot 覆盖、每槽只留一份。
  - `test_archive_blocked_when_any_side_unreadable_keeps_old_archive`：读故障时存档 503、
    原存档 `archive_id` 不变、审计留 `blocked_unreadable`。
  - `test_rollback_after_full_cutover_restores_inventory_phase_and_version`：切槽后回档，
    4 键回到 `source_only`、阶段/台账回退、版本仅在成功后 +1、其他槽后来新增的键仍在、
    既有流水保留且新增 `slot_rollback=completed`。
  - `test_rollback_restores_migrating_midpoint_and_removes_later_added_slot_key`：
    存档于 migrating 中点（both=1），回档精确回到该中点，并清掉存档后直插目标槽的新键。
  - `test_completed_rollback_requires_new_archive`：同一存档重放 409，重新存档后开启新一轮。
  - `test_pending_recovery_pauses_slot_writes_but_other_slots_keep_working`：中断后清点
    `pending_recovery`、名单 null、该槽迁移/补键 409，其他槽复制 200。
  - `test_resume_rollback_after_fault_cleared_completes_with_original_archive`：
    解除后续作 `resumed=true`、源端阶段 `skipped`、写入暂停随之解除。
  - `test_pending_recovery_survives_restart_and_resumes`：**销毁 Drill 对象并新建**
    （同数据目录，模拟进程重启），待恢复状态从 control 库读回，续作成功。
  - `test_interrupted_at_source_stage_resumes_and_skips_nothing_done`：故障发生在第一阶段，
    重启后两端都实际替换（无 skipped），验证阶段机从 `not_started` 续作。
  - `test_node_wide_write_fault_also_interrupts_rollback`、
    `test_write_fault_blocks_normal_migration_too`：整节点写入故障与常规写入守卫。
  - `test_archive_delete_guard_and_reset_clears_rollback_state`：待恢复期间禁删存档，
    复位清空存档/作业/故障并重新播种。
  - `test_re_archive_after_completed_job_allows_fresh_rollback`：回档完成后重新存档
    （新 `archive_id`）可开启新一轮回档，且 `resumed=false`。
  - `test_service_layer_rollback_without_archive_raises`：无存档回档 404。
- 既有的并发线性化、真实 uvicorn 交错压测等用例仍全部通过（见下）。

### 3.2 端到端冒烟脚本对真实 uvicorn 进程：46/46 PASS

以最终代码启动 `uvicorn app.main:app --host 127.0.0.1 --port 8000`
（`DRILL_DATA_DIR=/tmp/drill-live-data`，模块级 `app` + lifespan 自动播种，
与容器 CMD 同构），执行 `BASE_URL=http://127.0.0.1:8000 python3 scripts/smoke.py`。
原 27 项迁移/待查断言全部保留，新增 19 项存档/回档断言。新增段落实测输出：

```
-- 存档/回档：复位后先为槽 4877 建立存档 --
  PASS  建立存档 -> 200，同点读到源端 4 键、目标端 0 键
  PASS  每槽只留一份存档（重复建立覆盖旧存档）
  PASS  任一端读不全 -> 503 archive_read_incomplete
  PASS  读不全时原存档保留
-- 存档后把槽 4877 整槽迁走，再回档 --
  PASS  回档前：4 键全部 target_only、阶段 target_owned
  PASS  后来新增的键落在别的槽
  PASS  回档 -> 200 completed、版本递增、用的是原存档
  PASS  回档后：4 键回到 source_only、阶段 source_owned、目标端清空
  PASS  其他槽不受影响：后来新增的键仍在
  PASS  审计新增 slot_rollback 回档流水，且既有迁移流水保留
  PASS  同一存档重复回档 -> 409 rollback_already_completed
-- 回档中断演练：注入写入故障 -> 待恢复；解除后用原存档续作 --
  PASS  写入报错导致回档中断 -> 503 rollback_interrupted / pending_recovery
  PASS  清点只显示待恢复：status=pending_recovery、三份名单为 null
  PASS  回档状态接口显示待恢复作业（阶段 source_restored、带 last_error）
  PASS  待恢复槽写入暂停 -> 409 slot_rollback_pending
  PASS  其他槽写入不受影响 -> 200
  PASS  解除后续作 -> 200 completed、resumed=true、仍是同一存档
  PASS  续作完成后清点恢复 ok，4 键回到 source_only
  PASS  回档作业收敛为 completed
== 全部 46 项检查通过：http://127.0.0.1:8000 ==
```

原 27 项迁移/待查断言在同一轮运行中同样全部 PASS（健康检查、复制未删源、
409 守卫、整槽流程、单槽待查与故障审计），脚本退出码 0。

运行后数据目录确认为三个独立 SQLite 库（WAL 模式）：
`node-a.sqlite3`、`node-b.sqlite3`、`control.sqlite3`（各带 `-wal/-shm`）。

### 3.3 手工 curl 关键真实响应（节选）

```jsonc
// POST /api/drill/reset
{"reset":true,"seeded_keys":21,"tracked_slots":17,"cluster_version":0}

// POST /api/migration/replicate  {"key":"order:{batch-001}:meta"}
{
  "slot": 4877, "key": "order:{batch-001}:meta", "action": "replicate",
  "outcome": "replicated", "source_present": true, "target_present": true,
  "value_match": true, "cluster_version": 1,
  "inventory_url": "/api/inventory/slots/4877"
}

// GET /api/inventory/slots/4877 （复制后、删源前）
snapshot snap-72ef7ab9e6b6 version 1
counts {'source_only': 3, 'target_only': 0, 'both': 1, 'source_total': 4, 'target_total': 1}
source_only ['order:{batch-001}:items', 'order:{batch-001}:payment', 'order:{batch-001}:shipping']
both        ['order:{batch-001}:meta']
target_only []

// POST /api/migration/delete-source  {"key":"order:{batch-001}:items"}  -> HTTP 409
{"error":"target_key_missing","message":"目标节点 node-b 尚无键 'order:{batch-001}:items'：
  按演练规则“目标端有键才能删源”，本次删源被拒绝，源键保持不变。请先调用复制步骤。",
 "key":"order:{batch-001}:items","slot":4877,"code":"target_key_missing"}

// 注入槽 1425 故障后 GET /api/inventory
pending slot: 1425 pending_check lists= None None None
  reason= slot_read_fault:node-b（演练注入：目标端该槽库存无法核实）
normal slot example: 2007 source_owned {'source_only': 1, 'target_only': 0, 'both': 0, ...}
```

`GET /docs` 实测 `HTTP 200`（HTML 含 Swagger UI 标识）；`GET /` 实测
`HTTP 200`，内联脚本经 `node --check` 语法通过（新增存档/回档/待恢复渲染）；
`/openapi.json` 列出 21 个路径（含 7 个存档/回档路径）。

### 3.4 静态核对

- `ruff check app tests scripts/smoke.py` → **All checks passed!**（配置见 `ruff.toml`，
  忽略 FastAPI 路由默认值 `Depends()` 的 B008 惯用法）。
- `python -m py_compile` 覆盖 `app/*.py`、`tests/*.py`、`scripts/smoke.py` 全部通过；
  `node --check` 校验首页内联 JS 通过；`bash -n scripts/smoke.sh` 通过。
- `docker-compose.yml` 经 PyYAML 解析：服务 `['slot-migration-drill']`、
  卷 `['drill-data']`；两个脚本均已加可执行位。
- 依赖在干净 venv 中按 `requirements.txt` / `requirements-dev.txt` 安装成功
  （fastapi 0.115.6、uvicorn 0.34.0、pydantic 2.10.4、pytest 8.3.4、httpx 0.28.1、ruff 0.17.6）。

### 3.5 回档中断重启与原子替换的真实实测（本机）

**真实进程重启续作**（不只是测试夹具里新建对象）：对以 `DRILL_DATA_DIR=/tmp/drill-live-data`
运行的 uvicorn，先存档槽 4877 → 整槽迁走 → 在 node-b 注入 `block_write` →
回档得到 `503 rollback_interrupted`、作业 `phase=source_restored`；随后 `pkill`
终止 uvicorn 并以**同一数据目录**重新启动。重启后实测：

```
# 重启后清点（内存故障开关已消失，但作业从 control.sqlite3 读回）
status: pending_recovery
lists null: True True True
rollback: {"state": "pending_recovery", "archive_id": "arc-9c2540d5f049",
           "last_error": "node-b: StoreUnavailable: ... simulated per-slot write fault",
           "phase": "source_restored"}
# 该槽写入仍暂停、其他槽照常
POST /api/migration/replicate {order:{batch-001}:meta} -> HTTP 409 slot_rollback_pending
POST /api/migration/replicate {cart:user:1001}        -> replicated（槽 3725，不受影响）
# 重入回档接口续作
POST /api/slots/4877/rollback -> 200
  resumed=true, replaced.node-a.skipped=true, replaced.node-b={deleted:4, inserted:0},
  cluster_version=10
# 续作后：4 键回 source_only、阶段 source_owned、cutover_at=None、写入恢复 200
```

**原子替换的真实失败回滚**：在 node-a 的 `keys` 表上建 `BEFORE INSERT ... RAISE(ABORT)`
触发器，让 `replace_slot_keys` 在事务内插入存档行时抛真实 `sqlite3.OperationalError`。
实测该节点槽内键数维持故障前现场（DELETE 随 ROLLBACK 一并撤销、无半写入、
`conn.in_transaction=False`），作业停留 `not_started/pending_recovery`；移除触发器后续作
成功，两端精确回到存档（脚本输出 `ATOMIC_REPLACE_OK`）。

### 3.6 回档相关接口实测一览（真实 HTTP 状态码）

| 调用 | 实测结果 |
|---|---|
| `POST /api/slots/4877/archives` | 200，`source_key_count=4/target_key_count=0`，`archive_id=arc-*` |
| 读故障下再次建存档 | 503 `archive_read_incomplete`，原 `archive_id` 不变 |
| `GET /api/slots/archives` / `/api/slots/4877/archives` | 200；静态路由未被 `{slot}` 吞掉 |
| 无存档 `POST /api/slots/4877/rollback` | 404 `archive_not_found` |
| 切槽后回档 | 200 `completed`、`resumed=false`、版本 +1、目标端 `deleted=4` |
| 同一存档再次回档 | 409 `rollback_already_completed`；重新存档后 200 开启新一轮 |
| 写入故障下回档 | 503 `rollback_interrupted`，清点 `pending_recovery`、名单 null |
| 待恢复期间该槽迁移/补键 | 409 `slot_rollback_pending`（带 `resume_url`）；其他槽 200 |
| 解除/重启后续作 | 200 `completed`、`resumed=true`、原 `archive_id` |
| 待恢复期间 `DELETE .../archives` | 409 `slot_rollback_pending`；复位后存档与作业清空 |

---

## 4. 环境限制与未完成项（如实说明）

1. **本沙箱没有 Docker**：`which docker/docker-compose/podman/nerdctl` 均无，
   无 `/var/run/docker.sock`、无 `dockerd`，当前用户无 sudo。因此
   **`docker compose up --build` 未在本环境实际执行**，Docker 镜像构建也未验证。
   已做的等效验证：compose YAML 语法/结构校验、Dockerfile 逐行审查、
   按同一 `requirements.txt` 建干净 venv 装依赖、用与容器相同的
   `uvicorn app.main:app --host 0.0.0.0 --port 8000` 命令与 `DRILL_DATA_DIR`
   环境变量启动真实进程并通过全部冒烟。在装有 Docker 的交付环境执行
   `docker compose up --build` 即可复现；若构建期拉 PyPI/基础镜像受限，
   需配置镜像源（Dockerfile 未内置国内源）。
2. **这是流程与清点语义的演练模拟器，不是真 Redis Cluster**：
   没有实现 RESP 协议、GOSSIP/集群总线、真实槽迁移的 `MIGRATE`/`CLUSTER SETSLOT`
   状态机，也没有启动 Redis 容器；两个“节点”是同一 FastAPI 进程内的两个 SQLite
   库存文件（符合任务明确指定的“各用一个 SQLite 库存”）。槽位号用真实 Redis
   CRC16 计算，键名/hash-tag 规则真实，但复制的是 SQLite 行而非 Redis key。
3. **同点锁的作用域是单进程**：Docker CMD 固定单 uvicorn worker；
   若手工以多 worker/多副本部署，进程内锁不再跨进程（SQLite WAL + busy_timeout
   仍保证不损坏，但“全局线性化快照”需改为跨进程协调或单写者）。Compass 演练场景单实例足够。
4. **故障是演练注入**（模拟节点读故障/写入报错/槽校验挂起），不是从真实故障探测推导；
   代码同时对真实 `sqlite3.Error` 做了 pending/回滚兜底，并用触发器注入真实
   `RAISE(ABORT)` 验证了回档事务的原子回滚，但未做物理磁盘级故障实验。
5. **回档的粒度是“整个槽”而非单键**：按需求“用存档替换该槽两端库存”，回档会把该槽
   两端键集合整体回到存档时点（存档后对该槽的合法写入也会被一并回退）；存档只保留
   每槽最新一份（覆盖式），不保留多版本历史。存档/作业元数据存于 `control.sqlite3`，
   若该台账文件本身损坏则无法续作（节点库存文件不受影响）。
6. **无鉴权/多用户/持久化会话**：演练 API 与面板无认证，仅适用于内网演练；
   Swagger UI 静态资源默认走 CDN，浏览器在完全离线环境可能看不到渲染后的
   Swagger 界面（`/openapi.json` 与首页面板不依赖 CDN，功能不受影响）。
7. **未做的增强（如后续需要）**：真实 Redis 容器 + redis-py 的双节点对照、
   槽级 `CLUSTER SETSLOT` 状态机（importing/migrating）可视化时间线、
   清点快照的跨进程版本向量、多版本存档/单键级回档、CI 中加入 Docker build 与
   compose 健康检查等待。
8. 工作区改动目前**未创建 git commit**（按约定仅在用户要求时提交）；
   所有源码、测试、脚本、配置与本报告均在 `/workspace` 工作树中。

---

## 5. 交付前核对（改动清单）

本次为在既有工程上的增量改造，改动文件：

- `app/storage.py`：`NodeStore` 增加写入故障开关与原子 `replace_slot_keys`；
  `ControlStore` 新增 `slot_archives`、`rollback_jobs` 两表及存档/作业/台账替换方法，
  `reset` 同步清理新表。
- `app/services.py`：新增存档（同点读、读不全保留原档）、回档阶段机与续作、
  待恢复写入守卫、`pending_recovery` 清点/摘要、`block_write` 故障模式与总览字段。
- `app/models.py`：新增 `ArchiveSummary/ArchiveDetail/RollbackJobView/RollbackResult`，
  清点状态扩为三态，故障请求增加 `block_write`，节点状态增加写入故障字段。
- `app/main.py`：新增 7 个存档/回档路由（静态路径前置避免被 `{slot}` 吞掉）、
  标签调整为 5 组，首页面板增加存档/回档/写入故障按钮与待恢复渲染。
- `tests/test_rollback.py`（**新增**，15 个用例，含重启续作与第一阶段中断）；
  `tests/test_smoke_script.py` 追加两条回档场景文案断言；其余测试零修改。
- `scripts/smoke.py`：追加 19 项存档/回档/中断续作断言（27 → 46）。
- `README.md`、`DELIVERY.md`：更新 API 一览、保证机制、实测结果与余项。
- 已确认 `/workspace` 下无运行时 `data/` 入库（本地/测试数据均在 `/tmp` 或
  pytest `tmp_path`；`.gitignore` 忽略 `data/`、`*.sqlite3*`、缓存目录）。
- 最终验证顺序：ruff clean → `pytest tests/ -q` **42 passed** → 真实 uvicorn 启动 →
  `scripts/smoke.py` **46/46 PASS** → 真实 `pkill` 重启后待恢复续作成功 →
  触发器注入真实 SQLite 错误验证原子回滚 → `/docs` 与 `/` HTTP 200、`node --check` 通过。
- 验证用 uvicorn 进程已停止，8000 端口已释放，便于交付环境直接
  `docker compose up --build`（本沙箱无 Docker，compose 实际启动留待有 Docker 的环境）。
