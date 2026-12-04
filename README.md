# Redis Cluster 扩槽迁槽 · 双节点演练（FastAPI + 双 SQLite）

值班视角的迁槽清点演练：模拟 Redis Cluster 扩容时把槽从**源节点 `node-a`** 迁到
**目标节点 `node-b`**。两个逻辑节点各用一个独立的 SQLite 库存存放“已归槽的样例键”。
复制与删源是两个独立步骤，**目标端有键才允许删源**；清点时每个槽返回三份同点名单：

| 名单 | 含义 | 迁槽中的典型时刻 |
|---|---|---|
| `source_only` | 只在源端 node-a | 已归槽但**还没复制** |
| `both` | 两边都有 | **已复制、仍留在源节点**（值班最关心的状态） |
| `target_only` | 只在目标端 node-b | 源键已删、槽已切到目标 |

无法核实的槽返回 `status: "pending_check"`（待查），三份名单为 `null`，其余槽照常返回。

**槽位存档与回档**：想重做切槽前的操作时，可先为槽建立一份**同点存档**（保存同一时点
两端的完整键值与槽位台账，每槽只留一份），再用存档一键把该槽退回存档时点——两端该槽
库存与迁移阶段被存档替换、后来新增的键被清除，其他槽与既有流水不受影响。回档在写入报错
或服务重启后进入 `status: "pending_recovery"`（待恢复）：该槽写入暂停、清点只显示待恢复，
故障解除后用**原存档**重入回档接口即可续作，其他槽照常操作。

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 打开交互式文档： http://localhost:8000/docs
# 首页清点面板：     http://localhost:8000/
# 健康检查：         http://localhost:8000/health
```

数据保存在命名卷 `redis-slot-drill-data`（容器内 `/app/data`，含
`node-a.sqlite3`、`node-b.sqlite3`、`control.sqlite3`）。复位演练：

```bash
curl -X POST http://localhost:8000/api/drill/reset -H 'Content-Type: application/json' -d '{}'
```

停止：`docker compose down`（保留数据）；彻底清空：`docker compose down -v`。

## 本地直接运行（无 Docker）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export DRILL_DATA_DIR=./data          # 可选，默认 ./data
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

> 本仓库在 Python 3.11 上开发与自测；Docker 镜像使用 `python:3.12-slim`。
> 注意：容器 CMD 为单 uvicorn worker，这是“同点快照”进程内锁成立的前提。

## 在 /docs 试跑（推荐顺序）

打开 <http://localhost:8000/docs>，按标签分组操作；或直接用脚本：

```bash
bash scripts/smoke.sh                 # 自动等待服务并跑 46 项端到端断言
# 或： python3 scripts/smoke.py
```

手工 curl 主线（样例键 `order:{batch-001}:meta` 用 Redis CRC16 算法落在槽 **4877**，
同 tag 的 4 个键同槽）：

```bash
B=http://localhost:8000
curl -s -X POST $B/api/drill/reset -H 'Content-Type: application/json' -d '{}'
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool      # 初始：4 键全在 source_only

# 步骤一：复制（不删源）
curl -s -X POST $B/api/migration/replicate \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:meta"}'
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool      # meta 出现在 both

# 守卫：目标端没有 items 键，删源被 409 拒绝，源键不动
curl -s -i -X POST $B/api/migration/delete-source \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:items"}'

# 步骤二：目标已有 meta，删源成功 -> meta 进入 target_only
curl -s -X POST $B/api/migration/delete-source \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:meta"}'

# 整槽批量：先整槽复制，再逐键守卫删源（未复制的键进 blocked）
curl -s -X POST $B/api/slots/4877/replicate
curl -s -X POST $B/api/slots/4877/delete-source

# 待查演练：把槽 1425 在 node-b 上注入读故障 -> 该槽 pending_check，其余槽正常
curl -s -X POST $B/api/drill/faults -H 'Content-Type: application/json' \
  -d '{"scope":"slot","slot":1425,"node":"node-b","mode":"block_read"}'
curl -s $B/api/inventory | python3 -m json.tool
curl -s -X DELETE $B/api/drill/faults

# 存档与回档（重做切槽前的操作）
curl -s -X POST $B/api/slots/4877/archives                       # 每槽一份同点存档
curl -s -X POST $B/api/slots/4877/replicate                      # 之后把整槽迁走
curl -s -X POST $B/api/slots/4877/delete-source
curl -s -X POST $B/api/slots/4877/rollback | python3 -m json.tool  # 一键退回存档时点
curl -s $B/api/slots/4877/rollback-state                          # 查看回档作业

# 回档中断演练：注入写入故障后回档 -> pending_recovery（该槽写入暂停）；
# 解除故障后用同一存档续作完成（服务重启后也一样）
curl -s -X POST $B/api/drill/faults -H 'Content-Type: application/json' \
  -d '{"scope":"slot","slot":4877,"node":"node-b","mode":"block_write"}'
curl -s -i -X POST $B/api/slots/4877/rollback                    # 503 rollback_interrupted
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool       # status=pending_recovery
curl -s -X DELETE $B/api/drill/faults
curl -s -X POST $B/api/slots/4877/rollback                       # resumed=true，续作完成
```

## API 一览

| 方法与路径 | 作用 |
|---|---|
| `GET /health` | 健康检查、版本、数据目录、台账版本 |
| `GET /` | 内置清点面板（三份名单 + 一键迁移/故障演示，原生 JS） |
| `GET /docs` / `/redoc` / `/openapi.json` | Swagger / ReDoc / OpenAPI |
| `GET /api/overview` | 双节点键数、槽数、故障、跟踪槽数 |
| `GET /api/slots` / `GET /api/slots/{slot}` | 槽位阶段与计数摘要/详情 |
| `GET /api/keys?node=node-a\|node-b&slot=&key=` | 直接查看某节点 SQLite 库存 |
| `GET /api/inventory[?slot=N]` | **同点清点全部（或单个）已跟踪槽**，返回快照信封 |
| `GET /api/inventory/slots/{slot}` | 单槽同点清点 |
| `POST /api/migration/replicate` | 复制单键 源→目标（不删源，幂等） |
| `POST /api/migration/delete-source` | 删源单键；目标无键 → `409 target_key_missing`；可选 `require_value_match` |
| `POST /api/slots/{slot}/replicate` | 整槽复制源端全部键 |
| `POST /api/slots/{slot}/delete-source` | 整槽逐键守卫删源，未满足者列入 `blocked` |
| `POST /api/slots/{slot}/archives` | 建立/覆盖槽位存档：同一读事务读全两端键值+台账；任一端读不全返回 503 且保留原存档 |
| `GET /api/slots/archives` / `GET /api/slots/{slot}/archives` | 存档摘要列表 / 单槽存档详情（含完整键值） |
| `DELETE /api/slots/{slot}/archives` | 删除存档（有待恢复回档作业时 409 拒绝） |
| `POST /api/slots/{slot}/rollback` | 用存档回档该槽；中断后重入即用原存档续作（`resumed=true`） |
| `GET /api/slots/rollback-state` / `GET /api/slots/{slot}/rollback-state` | 回档作业列表 / 单槽作业状态（pending_recovery、completed） |
| `POST /api/drill/reset` | 清空库存/台账/存档/回档作业/故障并重新灌入 21 个样例键（17 个槽） |
| `POST /api/drill/seed` | 幂等补齐样例键 |
| `POST /api/drill/keys` | 追加自定义样例键（自动 CRC16 算槽并登记） |
| `GET/POST/DELETE /api/drill/faults` | 查看/注入/解除故障：`block_read`（待查）、`block_write`（回档中断演练） |
| `GET /api/audit/events` | 复制、删源、守卫拦截、故障、存档、回档的审计流水 |

## 同点时点是怎么保证的

1. **进程内可重入锁**：所有迁槽写步骤与每次清点都在同一把 `threading.RLock` 内，
   清点计算三份名单期间不会有任何复制/删源插入（线性化时点）。
2. **跨库单读事务**：清点用一条 SQLite 连接 `ATTACH` 两个节点库，显式 `BEGIN` 后
   在同一读事务里读取同槽两边数据（WAL + busy_timeout）。
3. **快照信封**：每次清点返回唯一 `snapshot_id`、UTC `taken_at` 和台账单调
   `cluster_version`，便于核对与审计。
4. **待查不编造**：任一边读取被故障开关阻断或抛出 SQLite 错误时，该槽
   `status=pending_check`、三份名单与计数为 `null`；逐槽捕获，不影响其他槽。

### 存档与回档是怎么保证的

1. **同点存档**：存档复用 `PairSnapshot`，在**同一读事务**里读取该槽两端完整键值
   （含 value 与 sha256），并同时快照槽位台账整行；任一端读不全（读故障/真实 SQLite
   错误）整体返回 503，**不写入/不覆盖 `slot_archives`，原存档原样保留**。每槽按主键
   只留一份存档，重复建立即覆盖。
2. **逐端原子替换**：回档对每个节点在**单事务**内 `DELETE 该槽旧行 → 插入存档行 →
   COMMIT`，失败整体 ROLLBACK（库存停在替换前一致状态）；只动该槽，其他槽的键不在
   事务范围内。进度持久化在 `rollback_jobs`：
   `not_started → source_restored → target_restored → completed`。
3. **中断可续作**：写入报错或进程重启后，作业留在 `pending_recovery`，清点只显示
   “待恢复”（名单为 `null`）并暂停该槽一切常规写入（409 `slot_rollback_pending`），
   其他槽照常；故障解除后重新 `POST .../rollback` 即按持久化阶段跳过已完成端、用
   **原存档**续作。重启不丢状态：存档与作业都在 `control.sqlite3`，内存故障开关
   重启后自然消失。
4. **版本与流水**：只有两端替换与台账回退全部成功后才递增 `cluster_version` 并写一条
   `slot_rollback=completed` 流水；既有审计流水一律保留。同一存档不自动重放
   （409 `rollback_already_completed`），重新存档后开启新一轮回档。

槽位号使用与 Redis 一致的 CRC16（`CRC16(key) % 16384`，支持 `{hash tag}`），
已用 `crc16("123456789")==0x31C3`、`KEYSLOT foo==12182`、`KEYSLOT hello==866` 核对。

## 测试

```bash
pip install -r requirements-dev.txt
pytest tests/ -v          # 42 个用例：算法、流程、守卫、待查、存档/回档/重启续作、并发交错、冒烟子进程
bash scripts/smoke.sh     # 对已启动服务的 46 项端到端断言
ruff check app tests scripts/smoke.py   # lint（B008 为 FastAPI Depends 惯用法，已配置忽略）
```

详细实现说明、实测结果与未完成项见 **[DELIVERY.md](DELIVERY.md)**。
