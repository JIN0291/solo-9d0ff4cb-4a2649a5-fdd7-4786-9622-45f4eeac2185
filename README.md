# 运单箱号迁移服务

把旧库里"逗号分隔字符串"形式的运单箱号，迁移成 SQLite 明细表，并通过 FastAPI 同时对外提供：

- **旧端**：整单读取 / 凭修订号整单换箱（乐观锁，过期提交退回并保留当前箱号）
- **扫描端**：逐箱增删
- **回填管理端**：分批把旧库运单物化为明细行，支持暂停、重启续跑、与在线改箱交错
- **旧库失联容错**：发货途中旧库临时读不到时，已迁单（明细已物化）在旧端、扫描端照常查询与改箱；
  必须读旧库的请求快速返回 503；回填进度仍可查并标出失联；旧库恢复后后台回填自动续跑

## 目录

```
app/
  config.py           环境变量配置
  database.py         SQLite 连接、建表、旧库只读 ATTACH（按需挂载、失联转换）
  legacy.py           旧库可用性监控（自动探测 + 管理员强制开关，503 闸门）
  models.py           Pydantic 报文模型
  services.py         运单读视图、整单换箱、逐箱增删、物化
  backfill.py         分批回填与后台回填线程（失联挂起、恢复自动续跑）
  main.py             路由与应用工厂
scripts/
  seed_legacy.py      生成旧库样例（已存在则不动）
  entrypoint.sh       容器入口：先播种旧库再启动服务
  smoke_test.py       端到端自测脚本（回填×改箱交错、过期提交、重启续跑、失联容错）
tests/                pytest 用例（含 test_legacy_outage.py 失联专项）
data/                 SQLite 数据目录（compose 挂载卷）
Dockerfile / docker-compose.yml
```

## 一键启动（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

首次启动会在 `./data/legacy.db` 播种旧库样例（10 张运单，含空箱串、重复箱号等边界数据），
新库 `./data/boxes.db` 自动建表。停止后再启动，回填进度从 `backfill_state` 表恢复。

## 本地直接运行（无 Docker 时）

```bash
export PYTHONPATH=.pydeps
python3 scripts/seed_legacy.py
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 演示流程（/docs 或 curl）

1. 先看旧端读到的旧库数据（此时以旧字符串为准，`backfilled=false`）：
   `GET /api/legacy/waybills/WB0001`
2. 跑一批回填：`POST /api/admin/backfill/run?batch_size=3`，查看进度 `GET /api/admin/backfill/status`
3. 对**还没回填**的运单先在扫描端删一个箱（触发即时物化），再继续回填，确认被删箱号不会被写回
4. 旧端整单换箱：先 `GET` 拿 `revision`，`PUT` 时带上 `expected_revision`；
   期间若扫描端改过箱子，修订号变大，旧提交收到 `409` 且当前箱号原样保留，重新读最新修订号再提交即可
5. `POST /api/admin/backfill/start` 可让后台线程自动跑完剩余批次，`stop` 停止
6. **失联演练**（`旧库失联管理` 分组）：
   - 先回填几张运单，再 `POST /api/admin/legacy/offline` 宣告旧库失联
   - 已物化运单（如 `WB0001`）的 `GET`、扫描端增删箱、旧端整单换箱全部照常成功
   - 未物化运单的单笔读/写、`GET /api/legacy/waybills` 全量查询、`POST /api/demo/waybills/{code}`
     新建请求一律返回 **503**，响应体带 `legacy_available=false`
   - `GET /api/admin/backfill/status` 仍返回回填计数，并带 `legacy_available / legacy_force_offline /
     legacy_last_error`；失联时 `legacy_total=-1`
   - `POST /api/admin/legacy/online` 恢复（会真实探测一次旧库），未物化运单重新可读
   - 失联期间 `POST /api/admin/backfill/start`：后台线程挂起并周期探测，旧库恢复后**自动续跑**，
     无需再次 start；探测间隔由 `BACKFILL_RETRY_INTERVAL`（默认 2 秒）控制
   - 真实失联（如旧库文件被卸载）会在首次访问时自动标记；文件恢复后
     `POST /api/admin/legacy/probe` 或后台线程的周期探测都会自动恢复服务

## 自测

```bash
PYTHONPATH=.pydeps python3 -m pytest tests/ -v
PYTHONPATH=.pydeps python3 scripts/smoke_test.py
```

## 设计与一致性说明

- **物化是唯一的迁移动作**：回填批次和在线接口走同一个 `materialize_locked()`。新库已有该运单时，
  回填只补登状态、绝不重写明细，因此"回填把已移除箱号写回来"不可能发生。
- **同一修订、同一组箱号**：两端共用同一个读视图，物化前读旧库字符串拆分结果，物化后读明细表；
  任何成功写操作（整单换箱 / 增箱 / 删箱）都让 `revision + 1`；幂等增删不推进修订号。
- **过期提交**：旧端 `PUT` 在事务内比对修订号，不一致直接回滚并返回 `409 + 当前修订号 + 当前箱号`；
  若该运单尚未物化，连物化动作也随事务一起回滚，不留副作用。
- **重启续跑**：回填状态落盘；启动时把残留 `processing` 回收为 `pending`，物化本身幂等可重试。
- **存储**：WAL 模式、写操作串行化（进程内写锁 + `BEGIN IMMEDIATE`），旧库以只读 URI 方式 ATTACH，
  对旧库的 INSERT/UPDATE/DELETE/DDL 实测均被 SQLite 拒绝。

### 旧库失联容错（v1.1）

- **按需 ATTACH，已物化运单不碰旧库**：主库连接与旧库挂载解耦（`get_conn(with_legacy=False)`）。
  已物化运单的读视图、扫描端增删、旧端整单换箱只开主库连接，旧库失联甚至挂载超时时都照常工作。
- **卡住的旧库请求不阻塞已迁单改箱**：连接在写锁之外获取，未物化请求在 ATTACH 处等待/失败时
  不持有写锁，其他线程对已物化运单的提交立即完成（有专门的并发断言）。
- **503 闸门**：`app/legacy.py` 的 `LegacyMonitor` 记录两类状态——自动探测（ATTACH/查询抛
  `sqlite3.Error` 即标记失联，探测成功自动恢复）与管理员强制开关（`/api/admin/legacy/offline|online`）。
  闸门关闭后，必须读旧库的请求在打开连接前快速失败，统一由异常处理器返回
  `503 + legacy_available=false`，覆盖：未物化运单的单笔读/写、全量查询、无法核对单号的新建请求、
  回填批次。
- **回填中途断开**：每张运单独立连接、独立事务。已提交的运单保持 `done`（计数可查）；没处理完的
  留在 `processing`，下一批次（闸门打开后）或进程重启时统一回收为 `pending` 重试，物化幂等无副作用。
- **后台线程失联不退出**：`BackfillRunner` 失联时按 `BACKFILL_RETRY_INTERVAL` 周期真实探测，
  同一份旧库恢复可读后从上次进度自动续跑，无需人工再次 start。
- **进度接口不依赖旧库**：`GET /api/admin/backfill/status` 只查新库，失联时仍返回
  pending/processing/done 计数与失联标记；此时无法统计旧库总量，`legacy_total=-1`。

## 实测记录（本仓库交付前）

- `pytest tests/`：26/26 通过——16 项基线（迁移前读视图、分批回填、交错改箱、过期提交、幂等、重启恢复）
  + 10 项失联专项（强制下线/真实文件失联、已物化读写不中断、503 覆盖面、进度标记、中途断开重试、
  后台线程挂起与恢复自动续跑）。
- `scripts/smoke_test.py`：27/27 通过，端到端覆盖 A 回填 / B 回填×改箱交错 / C 过期提交 / D 重启续跑 /
  E 后台线程并发 / F 失联 503 与已物化照常 / G 中途断开恢复自动续跑。
- 真实 uvicorn 进程走 HTTP 验证（18 项）：`/docs`、`/openapi.json`（18 条路径）、强制下线与真实文件
  失联两种场景下的已物化改箱、6 类请求 503、进度标记、后台线程挂起后随文件恢复自动续跑、失联期改动保留。
- 重启实测：置 `processing` 模拟崩溃 → 重启后自动回收为 `pending` → 续跑批次对已存在明细走 skip 分支（`materialized=0, skipped=1`），在线改动全部保留。
- 并发压力：5 线程（4 扫描端持续打已物化运单 + 1 线程反复切换失联开关）3 秒混合负载，0 错误、0 死锁、
  无重复箱号、10 张运单回填全部完成、修订号与视图一致。

## 已知余项

- 写锁是**单进程内**串行化；若未来要多副本部署，需改用单写节点或引入外部锁/队列（当前 compose 单实例足够）。
- 回填状态只跟踪旧库运单；旧库在服务运行期间新增运单时，下次闸门打开后的回填调用会自动补登 pending（`seed_pending` 每次先跑）。
- 失联闸门是**单进程内**状态：多副本部署时各实例独立探测，管理端强制开关不会跨实例同步（当前 compose 单实例足够）。
- 未接入认证鉴权，管理端接口（含失联开关）默认仅在内网演示使用，上生产需补网关/鉴权。
- 本环境无 docker 二进制，compose 配置沿用标准 v3 语法（未改动），未在本机实际 `docker compose up`；
  本地以真实 uvicorn 进程 + 临时数据目录做了等价的端到端 HTTP 实测。

