# 分布式文件系统（课程设计第六题）

Python 3.10+ 实现，自研轻量 RPC。当前进度：**D1–D20 全部完成并收尾**
（第一周骨架/持久化/基本操作/设计文档；第二周双副本管道、副本表、租约、缓存、
心跳/降级写/修复、T1–T5、日志收尾；第三周恢复闭环 D15、T1–T9 矩阵报告 D16、
实验报告核心章节 D17–D18、加分项 D19、打包/演示/AI 说明 D20），并额外提供
**本地 Web 操作控制台**（`python -m src.web.server`，标准库实现，无第三方依赖）。
核心文档：`docs/design.md`、`docs/report.md`、`docs/test_report.md`、
`docs/bonus.md`、`docs/ai_usage.md`、`docs/demo_rehearsal.md`、`docs/final_summary.md`。

## 已完成

### D1：骨架与 RPC 框架

- 五进程拓扑：元数据服务器 MDS、两个数据节点 DN、两个客户端服务；
- 长度前缀 + JSON 的 RPC 框架（线程池服务端、持久连接、超时、自动重连）；
- 确定性故障注入层（延迟 / 抖动 / 按方法丢包）；
- 统一日志格式（控制台 + `logs/<component>.log`）；一键启动 / 停止 / 测试脚本。

### D2–D3：元数据服务与持久化

- inode 命名空间树：路径归一化、父子索引、`mkdir/create/delete/stat/list`；
- WAL（`data/mds/wal.log`）：每次变更一条 JSON 记录，fsync 后才返回成功；
- 快照（`data/mds/snapshot.json`）：原子写入，记录覆盖的 seq；
- 启动恢复：加载快照 → 回放 `seq > snapshot.seq` 的 WAL → 重新 checkpoint；
- 自动 checkpoint（每 100 次变更）/ 显式 `checkpoint` / 关闭时 checkpoint；
- WAL 尾部损坏检测与截断；`RLock` 串行化保证多客户端并发安全；
- `update` 接口：size/version/chunks/mtime/mode，version 单调不减。

### D4：数据节点 chunk 存储

- `chunks/<chunk_id>.dat` + `chunks/<chunk_id>.meta.json`（size、SHA-256、created）；
- 两阶段写入：临时文件 fsync → `os.replace` → 原子写 sidecar；
- 读取时校验 SHA-256，被篡改抛 `ChecksumMismatchError`（D15 修复用）；
- `put_chunk` 支持期望校验和，不匹配拒绝写入且旧数据保留；
- 重启扫描重建索引；sidecar 缺失/不一致按实际内容重建；清理残留临时文件与孤立 sidecar；
- chunk id 白名单防路径穿越；默认上限 8MB；`delete_chunk` 幂等。

### D5：客户端七个基本操作

- `src/client/fs.py` 的 `DFSClient`：`mkdir / touch / write / read / rm / stat / ls`；
- `write`：按 chunk 切分 → 逐块上传到 DN（带 checksum）→ 一次 `update` 提交元数据
  （size、version+1、chunk 列表）→ 尽力删除旧版本 chunk；
- `read`：按元数据取各 chunk、校验 SHA-256、拼接并核对总大小；
- chunk 放置：按 `(inode_id + chunk_index) % 2` 在 dn1/dn2 间轮转（D8 起扩展为双副本）；
- 上传失败或元数据提交失败时清理已上传的新 chunk；
- `src/client/cli.py` 提供对应子命令。

### D6：端到端单副本联调与操作日志

- 统一操作日志 `logs/ops-<name>.log`，每行 JSON：
  `{"ts","pid","op","file","ver","result","detail"}`，成功/失败都记录；
- `scripts/demo_d5_d6.ps1`：对运行中集群执行完整演示并打印日志；
- `tests/test_client_e2e.py`：9 项端到端测试（含 CLI 子命令、跨客户端读取、
  整个集群重启后数据恢复、失败日志）。

### D7：设计文档

- `docs/design.md` 补齐：架构图、进程与端口、接口表（MDS/DN/客户端）、
  一致性模型声明、WAL/快照恢复流程、chunk 写入/读取流程、操作日志格式、局限性。

### D8–D9：双副本写复制管道与 MDS 副本表

- `src/dn/replication.py`：主 → 从复制管道。`put_chunk` 新增可选参数
  `pipeline`（下一跳列表 `{"dn_id","host","port"}`）；主副本先本地落盘 +
  SHA-256 + fsync，再转发给下一跳并等待其 ack，只有下游完成 fsync 和校验后
  才向上游返回 ack（两级 fsync）；
- 下游失败或 ack 无效时主副本回滚删除本地 chunk 并抛 `ReplicationError`；
  非法管道返回 `InvalidPipelineError`；`put_chunk` 回复新增 `dn_id`、
  `replicas`（按 ack 顺序的副本链）、`fsynced`；
- 客户端默认 `replicas=2`（`DEFAULT_REPLICATION`），`write` 只向主副本发起
  请求并携带次副本管道，校验 ack 的副本列表与放置计划一致后才提交 MDS
  元数据；任一环节失败则尽力删除所有已规划/已上传的新副本，旧元数据与旧数据
  保持不变；
- MDS 副本表：`MetadataStore` 按 inode 的 `chunks` 维护
  `chunk_id -> {inode_id, version, index, size, checksum, replicas, primary}`，
  随 `update` / `delete` 的 WAL 记录更新并在启动时由快照 + WAL 重建；新增
  RPC `replica_table`、`get_replicas(chunk_id)`；
- 双副本写入后两个 DN 上内容与校验和一致，读路径按副本顺序自动回退
  （为 D12/D13 的 T3 提供基础）；
- 覆盖写后旧版本全部副本被回收，副本表同步移除旧条目。

### D10：文件锁/租约管理器

- `src/mds/leases.py`：per-file 租约；`r` 租约共享（多读者可同时持有），`w` 租约独占
  （与同 inode 的任何读写租约冲突）；内部使用单调时钟 deadline；
- MDS RPC：`open(path, mode="r"|"w", client_id, ttl)` 返回
  `{path, inode, version, chunk_replicas, lease}`；另有 `renew_lease`、
  `release_lease`、`list_leases`、`sweep_leases`；
- 冲突返回错误码 **`LEASE_BUSY`**，`RemoteError.details` 携带
  `retry_after`（冲突租约剩余时间）、`inode_id`、`mode`、`holders`；
  RPC 框架扩展为可透传异常 `wire_code` 与结构化 `details`；
- 过期清扫：每次租约操作前惰性清理 + MDS 后台清扫线程（`--server.stop` 钩子关闭）；
- `commit_write(file_id, version, chunks, lease_id, client_id)`：校验写租约与
  `version == current+1`，提交后 version 单调 +1、自动释放写租约并广播失效；
- 客户端写流程：`open(w)` 拿写租约（`LEASE_BUSY` 时按有界轮询自动重试）→ 上传
  chunks（超过 TTL/2 自动 `renew_lease`）→ `commit_write`；任何失败都会释放租约，
  `LEASE_BUSY` 不再造成永久占用；两客户端并发写串行化为版本 1/2，无半写、无死锁。

### D11：客户端缓存与缓存一致性

- `src/client/cache.py` 的 `ClientCache`：内存缓存 + 磁盘镜像
  `cache/<client>/v<version>/inode-<inode_id>.bin|.json`（meta 含
  path/inode/version/size/checksum/cached_at）；写入原子替换；
- 读路径：先 `open(r)` 从 MDS 取最新版本（打开时版本校验）→ 查内存 → 查磁盘当前
  版本并校验 size/SHA-256 → 命中直接返回；未命中才读 DN、校验并写回缓存；
- 三级一致性保障全部实现：
  1. **写时失效为主**：MDS `commit_write` / 文件 `delete` 向 `register_client`
     注册的客户端失效端点推送 `invalidate(file_id, version)`，客户端清除内存条目与
     该 inode 所有版本磁盘文件；写入者在提交成功后也清除自身缓存；
  2. **版本号校验兜底**：每次折 `open` 返回的版本与缓存条目不一致即淘汰重取；
  3. **TTL 过期兜底**：条目超过 `cache_ttl`（默认 5s，`DFS_CACHE_TTL`/`--cache-ttl`）
     自动淘汰并回源 DN；
- 每个 `DFSClient` 启动一个临时失效监听 RPC 并注册到 MDS（关闭时注销）；
  `client1/client2` serve 进程也会注册并清理共享磁盘缓存目录；
- 读操作日志新增 `detail.cache`（hit/miss）、`cache_source`
  （memory/disk/dn）、`cache_reason`（cold/version_mismatch/ttl_expired/corrupt_cache）
  及累计 `cache_hits/cache_misses/cache_hit_rate`；关闭时在组件日志输出缓存汇总；
- `DFSClient.cache_stats()` 提供统计；T5 重启客户端可复用磁盘缓存，T6 写后失效后
  再读拿到新版本。

### D12：心跳故障检测、读故障切换、降级写与待修复副本

- `src/mds/membership.py` 的 `DNMonitor`：DN 每 `DFS_HEARTBEAT_INTERVAL`（默认 1s）
  向 MDS 发送 `heartbeat_dn(dn_id, host, port, chunks, total_bytes)`；MDS 记录
  单调时钟 `last_seen` 与连续丢失次数，达到 `HEARTBEAT_MISS_LIMIT=3`（3s 无心跳）
  标记 `dead` 并写 WARNING 日志；后台监控线程每 ≤0.2s 清扫，`dn_status` 可查
  alive/dead、misses、heartbeat_age、reported_count 等；
- DN 入口 `src/dn/server.py`：`--mds-host/--mds-port/--heartbeat-interval`（默认连
  127.0.0.1:8000）；后台心跳线程重连自动恢复；首次/复活/收到 `needs_report` 时调用
  `report_chunks(dn_id, chunks)` 上报启动扫描得到的 chunk 清单；
  `start_all.ps1` 显式传入 MDS 地址；
- 读故障切换：`read` 按 `chunks[].replicas` 顺序请求，连接失败/校验不符自动切换
  下一存活副本（T3 验证 kill DN1 后读仍成功）；
- 降级写：主副本管道转发失败（`ReplicationError`，主副本本地已回滚）且主副本
  可达时，客户端重试只写主副本；chunk 元数据记录实际 `replicas=[primary]` 与
  `pending_replicas=[secondary,...]`；`commit_write` 返回 `degraded/degraded_chunks`
  并在副本表条目标记 `state="degraded"`；读操作日志记录
  `degraded/pending_repairs`；
- 待修复与副本补齐：`pending_repairs` RPC 列出降级 chunk；DN 重启上报后 MDS
  `report_chunks` 对比副本表给出 reported/expected/missing/extra/checksum_mismatches，
  `src/mds/repair.py` 的 `RepairManager.reconcile()` 让源 DN 通过
  `replicate_chunk(chunk_id, target)` 把 chunk 直接复制到复活 DN（数据不经过 MDS），
  成功后持久化 `chunks[].replicas`、清除 `pending_replicas`，副本表恢复 `healthy`；
  `repair_now` 可手动触发对账修复。

### D13：自动化故障测试 T1–T5 与故障注入脚本

- 独立测试脚本（可单独运行或一键运行）：
  - `tests/test_t1_concurrent_read.py`：两客户端并发读同一文件均成功、内容一致；
  - `tests/test_t2_concurrent_write.py`：两客户端并发写同一文件，租约串行化，
    version 单调为 1/2，无半写；
  - `tests/test_t3_dn_failover_read.py`：杀 DN1 后心跳 3 次超时判死（`misses=3`），
    客户端读自动切换 DN2 成功；
  - `tests/test_t4_dn_restart_repair.py`：DN1 宕机时降级写并登记待修复，重启 DN1
    上报 chunk 清单后自动从 DN2 补齐副本，元数据/副本表恢复健康；
  - `tests/test_t5_client_restart_cache.py`：客户端重启复用磁盘缓存，版本升级后
    打开时版本校验未命中并读取新数据；
- `tests/fault_harness.py`：T1–T5 共享的进程内集群夹具（心跳间隔 0.15s、3 次超时，
  自动等待 DN 注册与状态转换）；
- `scripts/kill_dn.ps1`：读取 `run/pids.json` 杀死指定 `dn1`/`dn2` 进程并打印注入
  与重启提示；
- `scripts/run_t1_t5.ps1`：一键依次运行 T1–T5 五个测试脚本（`-PythonExe` 可指定
  解释器）。

### D14：缓冲收尾、缺陷修复与日志字段补齐

- 关闭顺序修复：`src/mds/server.py` 与 `src/dn/server.py` 的 `main()` 先
  `server.stop()`（停止 RPC、租约清扫、DN 监控与心跳线程）再 checkpoint/关闭
  store，避免后台线程在 store 关闭后访问；测试夹具仍先停 server 再关 store；
- 缓存兜底修复：`ClientCache.lookup` 在当前版本磁盘元数据缺失时会扫描同 inode
  的旧版本残留，清理旧文件并记录 `cache_reason="version_mismatch"`（而非笼统
  `cold`），同时清理空版本目录；T5 与缓存重启测试均断言该字段；
- 操作日志字段补齐（`src/client/fs.py`）：
  - `mkdir`：`inode, mode`；`touch`：`inode, size, created`；`stat`：`inode`；
  - `write`：`inode, lease_id, bytes, chunks, replicas, notified,
    invalidation_failed, degraded, pending_repairs`；
  - `read`：`inode, bytes, chunks, cache, cache_source, cache_reason,
    cache_hits, cache_misses, cache_hit_rate, cache_memory_hits,
    cache_disk_hits, cache_stores`；
  - `rm`：`inode, kind, chunks, chunk_copies, notified, invalidation_failed`；
  - 所有日志继续保留固定字段 `ts, pid, op, file, ver, result`；
- 新增 `tests/test_d14_operation_logs.py` 逐字段核对上述日志；全量 **101 项测试**
  通过（见 `scripts/run_tests.ps1` 输出，可截图作为 D14 测试全绿凭证）；
- D8–D14 第二周收尾清单：五进程可启动、双副本管道/副本表、租约与缓存一致性、
  心跳判死与降级修复、T1–T5 一键脚本、日志字段与文档全部对齐。

### D15：恢复闭环与 MDS 重启状态恢复

- DN 完整性校验：`DNStore.verify_chunk(chunk_id)` 重算磁盘文件 SHA-256 并与
  sidecar 对比，返回 `{present, ok, reason(missing|size_mismatch|checksum_mismatch),
  expected, actual, size}`；DN RPC 新增 `verify_chunk`；DN 重启上报 chunk 清单时
  逐块校验并上报实际 checksum；
- MDS 对账：`report_chunks` 对比期望副本表，对 `missing` / `checksum_mismatch`
  副本调用 `RepairManager.mark_bad_replica` 移入 `pending_replicas`，随后
  `reconcile()` 从存活健康副本经 `replicate_chunk` 覆盖重建；
- 读路径自愈：客户端 `_fetch_chunk` 遇到 `ChecksumMismatchError` 或副本 reply
  校验和不符时调用新 RPC `report_bad_replica(chunk_id, dn_id, reason)`，MDS 标记
  坏副本并立即修复，读请求同时继续回退到健康副本；
- 主动巡检：`repair_now` / `scrub_chunks` 调 `RepairManager.scrub()` 对副本表
  全部存活副本执行 `verify_chunk`，发现缺失/损坏即登记并重建（`repair_now(scrub=False)`
  只重试 pending 修复）；MDS 记录 `repair_history(limit)` 结构化事件
  （`detected_bad_replica` / `repaired` / `repair_failed`）作为“坏副本被修复”证据；
- MDS 重启租约恢复：`LeaseManager` 将活跃租约原子持久化到
  `data/mds/leases.json`（acquire/renew/release/清理时更新，wall deadline 重启后
  换算单调 deadline 并丢弃已过期租约）；MDS 重启后未过期租约的 lease_id/owner/
  mode/inode/deadline 恢复，冲突仍返回 `LEASE_BUSY`、可续约/释放；副本表与
  `pending_repairs` 由 inode WAL/快照恢复；同时修复 `RPCServer.stop()` 未关闭
  已建立连接导致的“旧服务幽灵连接”问题。

### D16：全量测试矩阵 T1–T9、固定种子与测试报告

- 新增 `scripts/run_matrix_t1_t9.ps1`：固定 `RPC_FAULT_SEED=42`、
  `PYTHONHASHSEED=42`，一键运行 T1–T9 全部矩阵目标（含 T6 缓存写时失效、
  T7 租约超时释放、T8 MDS 崩溃恢复/租约恢复、T9 坏副本读路径/scrub/DN 重启
  上报修复）；
- 新增 `docs/test_report.md`：环境、总体结果、T1–T9 矩阵表、测试分类统计、
  复现命令、心跳/修复/操作日志摘录与报告截图清单；
- 全量测试通过（当前 116 项，含可选 Web 控制台 4 项与 D19 加分项 7 项）；D15 恢复
  专项测试位于 `tests/test_d15_recovery.py`（4 项），修复了 DN 重启上报后测试等待
  竞态与 RPC 服务端关闭连接问题。

### D17–D18：实验报告核心章节

`docs/report.md` 已按报告 8 章骨架完成主体初稿（内容较完整，可按学校模板/页数要求
节选代码块与压缩排版到 12–16 页，并补入实际截图）：

- 摘要、问题分析与设计思路（架构、进程端口、RPC 接口、一致性模型与取舍）；
- 实现细节（元数据与副本表、WAL/快照与恢复、租约状态机图、复制管道/降级写/恢复闭环、
  缓存与失效、心跳故障检测）；
- **关键代码逐段解释**：`WalLog.replay`/`MetadataStore._load/_apply_record/checkpoint`、
  `DFSClient.write` 分块与管道、`DN put_chunk`/`forward_put`、`LeaseManager.acquire/
  renew/release/require_write` 与 `commit_write`、`ClientCache.lookup/store/invalidate`、
  心跳超时判定与 `RepairManager.scrub`；
- 测试与运行情况（T1–T9 预期/实际表、日志摘录、测试期间发现并修复的典型 bug）、
  结果分析、局限性、心得；
- 第 5、6 章 AI 使用说明/反思为可直接核对的草稿模板（请按个人真实过程删改）。

### D19：加分项（每项独立测试验证，详见 `docs/bonus.md`）

| 加分项 | 实现要点 | CLI/配置 | 独立验证 |
|---|---|---|---|
| LRU 缓存替换 | `ClientCache` 内存 `OrderedDict`，命中 `move_to_end`，超容量淘汰 LRU 并删除其全部磁盘版本；统计 `lru_evictions` | `DFS_CACHE_CAPACITY` / `--cache-capacity` | `tests/test_bonus_lru.py`（2）PASS |
| 校验和坏副本修复 | D15 `verify_chunk` + `report_bad_replica`/`scrub` + 健康源 `replicate_chunk` 重建，修复历史留证 | `repair_now` RPC / 读路径自愈 | `tests/test_bonus_checksum_repair.py`（1）+ D15（4）PASS |
| 分块并行读写 | 每客户端惰性 `ThreadPoolExecutor`（默认 4），线程本地 DN RPC 连接；写并发上传+按索引组装+续约/失败清理；读并发取 chunk+按序校验拼接 | `DFS_PARALLEL_WORKERS` / `--parallel-workers` | `tests/test_bonus_parallel_io.py`（2）PASS |
| 简单权限位 | `Inode.owner/group/mode` POSIX 9 位 owner/group/other；root 绕过；stat/list/open/commit_write/create/delete/chmod 检查；新增 `chmod` RPC/API/CLI | `--user/--groups/--mode`、`chmod` | `tests/test_bonus_permissions.py`（2）PASS |

### D20：打包、AI 说明、演示彩排与提交清单

- `docs/ai_usage.md`：AI 工具使用范围表、AI 出错与修正案例（伪同步写风险、心跳
  端口 0、RPC 停止旧连接幽灵服务、缓存 reason、关闭顺序、测试竞态）、验证方法、
  反思与改进建议（提交前请按个人实际使用情况核对/删改）；
- `docs/demo_rehearsal.md`：5–8 分钟演示彩排脚本（启动/七操作/Web 控制台/杀 DN 心跳
  判死与读切换/篡改重启修复/加分项展示/收尾/故障排查/离线兜底）；
- `scripts/package.ps1`：按学号姓名生成 `学号_姓名.zip`：

  ```powershell
  powershell -ExecutionPolicy Bypass -File scripts\package.ps1 -StudentId "你的学号" -Name "你的姓名"
  ```

  只打包 `src`、`tests`、`scripts`、`docs`、`README.md`，自动排除
  `__pycache__`/`.pyc`、运行期 `logs/data/cache/run` 与 `.git`；
- 提交清单：完整代码（`src/`、`tests/`、`scripts/`）、`README.md`、`docs/` 全部文档
  （设计/测试报告/实验报告核心章节/加分项/AI 使用/彩排/原实施方案）、自动化测试
  日志与截图（按 `docs/test_report.md` 与 `docs/demo_rehearsal.md` 采集）、最终
  `学号_姓名.zip`。

### 可选：本地 Web 操作控制台（`src/web/`）

- 启动集群后运行：

  ```powershell
  python -m src.web.server --port 8080
  # 打开浏览器访问 http://127.0.0.1:8080
  ```

  可选参数：`--bind-host`（HTTP 绑定地址）、`--host`/`--mds-port`/`--dn1-port`/
  `--dn2-port`、`--log-dir`、`--cache-dir`、`--pids-file`；
- 页面功能：
  - **集群状态面板**：MDS ping/seq/inodes/clients、DN1/DN2 心跳状态
    （alive/dead、misses、heartbeat_age、chunks/bytes、reported_count）、
    待修复数、租约数、副本条目数；
  - **文件操作**：`mkdir / touch / ls / stat / read / write / rm`，路径输入、
    内容编辑与读取展示、目录列表点击跳转；
  - **缓存与失效演示**：顶部“客户端身份”可切换 `web1`/`web2` 等多个长连接
    `DFSClient`（各自缓存目录与失效监听）；显示当前客户端命中率、memory/disk
    命中、stores、invalidations 等，并列出 `logs/ops-<client>.log` 的 detail；
    如 web1 读缓存后 web2 写同一文件，MDS 推送 invalidate，web1 再读可见
    `cache=miss/cache_reason=cold` 拿到新版本；
  - **故障注入与修复**：DN 卡片提供“杀 DN / 重启 DN”按钮（基于 `run/pids.json`
    与本机进程重启），可观察 `dn_status` 从 alive→dead（3 次心跳超时）与重启后
    `report_chunks`；提供“触发巡检修复 (scrub)”按钮，展示 `detected_bad_replica`
    / `repaired` 事件历史；
  - **日志查看**：切换查看 `logs/mds.log`、`logs/dn-dn1.log`、`logs/dn-dn2.log`、
    `logs/web.log`、`logs/client1.log` 等尾部日志；
- 后端 JSON API（供页面/脚本调用）：`GET /api/status`、`/api/replicas`、
  `/api/repairs`、`/api/ls`、`/api/stat`、`/api/read`、`/api/ops`、`/api/logs`；
  `POST /api/mkdir`、`/api/touch`、`/api/write`、`/api/rm`、`/api/repair_now`、
  `/api/kill_dn`、`/api/start_dn`；
- 定位：本地演示/答辩工具，默认仅绑定 `127.0.0.1`，无鉴权/HTTPS，不应暴露到
  公网；故障按钮只操作本机 pid 与 `run/pids.json`。

## 目录结构

```
Distributed-file-system/
├── src/
│   ├── common/          # 配置、异常、日志、操作日志
│   ├── rpc/             # framing / fault / server / client
│   ├── mds/
│   │   ├── server.py    # MDS 入口，注册 RPC 方法
│   │   ├── metadata.py  # inode 树 + 命名空间操作（线程安全）
│   │   ├── leases.py    # 读写租约、过期清扫、LEASE_BUSY + retry_after
│   │   ├── clients.py   # 客户端失效端点注册表
│   │   ├── membership.py  # DN 心跳成员表、3 次超时判死
│   │   ├── repair.py    # 待修复副本对账与从源 DN 复制补齐
│   │   └── persistence.py  # WAL + 快照原语
│   ├── dn/
│   │   ├── server.py    # DN 入口，chunk RPC + 心跳线程 + replicate_chunk
│   │   ├── replication.py  # 主从复制管道：转发、ack 校验、回滚错误
│   │   └── storage.py   # chunk 落盘、校验和、重启恢复
│   ├── client/
│   │   ├── fs.py        # DFSClient 客户端库（7 个操作 + 租约 + 缓存 + 降级写 + 操作日志）
│   │   ├── cache.py     # 内存 + 磁盘 v<ver> 缓存、TTL、失效与命中率统计
│   │   └── cli.py       # 命令行入口（文件操作 + serve + ping）
│   └── web/             # 本地 Web 操作控制台（server.py + index.html）
├── tests/               # 116 项自动化测试
│   ├── test_rpc.py              (17)
│   ├── test_metadata.py         (23)
│   ├── test_mds_rpc.py          (5)
│   ├── test_dn_storage.py       (15)
│   ├── test_dn_rpc.py           (3)
│   ├── test_client_e2e.py       (9)
│   ├── test_replication.py      (9)
│   ├── test_leases.py           (6)
│   ├── test_cache.py            (8)
│   ├── fault_harness.py         # T1-T5 共享五进程夹具
│   ├── test_t1_concurrent_read.py       (1)
│   ├── test_t2_concurrent_write.py      (1)
│   ├── test_t3_dn_failover_read.py      (1)
│   ├── test_t4_dn_restart_repair.py     (1)
│   ├── test_t5_client_restart_cache.py  (1)
│   ├── test_d14_operation_logs.py       (1)
│   ├── test_d15_recovery.py             (4)
│   ├── test_web_console.py              (4)
│   ├── test_bonus_lru.py                (2)
│   ├── test_bonus_parallel_io.py        (2)
│   ├── test_bonus_permissions.py        (2)
│   └── test_bonus_checksum_repair.py    (1)
├── scripts/             # start_all / stop_all / run_tests / demo_d5_d6 / kill_dn / run_t1_t5 / run_matrix_t1_t9 / multiprocess_test.py / package
├── docs/design.md       # 设计文档（D1-D16 定稿）
├── docs/test_report.md  # D16 测试矩阵报告与日志摘录
├── docs/report.md       # 实验报告 Markdown（按 PDF 8 章要求完善，含代码逐段解释/分析/体会）
├── docs/分布式文件系统课程设计实验报告.docx  # Word 版报告（已插入 §4 截图，可用 build_report_docx.py 重建）
├── docs/screenshots/    # 实验报告插图（9 张测试/修复/加分项截图）
├── docs/bonus.md        # D19 加分项实现与独立验证
├── docs/ai_usage.md     # D20 AI 使用说明与反思（提交版）
├── docs/demo_rehearsal.md  # D20 演示彩排清单
├── docs/final_summary.md   # D1-D20 最终收尾总结与提交检查清单
├── docs/compliance_checklist.md  # 对照课程 PDF 的逐项要求检查表
└── README.md
```

## 环境

- Python 3.10 及以上；仅标准库，无第三方依赖；
- Windows PowerShell 5.1 下验证。

> 如果 `python` 指向 Microsoft Store 的占位程序，脚本会静默失败；用
> `-PythonExe` 传入真实解释器路径，例如：
> `scripts\start_all.ps1 -PythonExe "D:\miniconda3\python.exe"`。

## 进程与端口

| 进程 | 角色 | 端口 | 启动命令 |
|---|---|---|---|
| mds | 元数据服务器（WAL + 快照 + 租约/副本表/心跳监控） | 8000 | `python -m src.mds.server --port 8000` |
| dn1 | 数据节点 1（chunk 落盘 + 1s 心跳） | 8001 | `python -m src.dn.server --dn-id dn1 --port 8001 --mds-port 8000` |
| dn2 | 数据节点 2（chunk 落盘 + 1s 心跳） | 8002 | `python -m src.dn.server --dn-id dn2 --port 8002 --mds-port 8000` |
| client1 | 客户端服务（接收缓存失效） | 8011 | `python -m src.client.cli serve --name client1 --port 8011` |
| client2 | 客户端服务 | 8012 | `python -m src.client.cli serve --name client2 --port 8012` |

数据目录：MDS `data/mds/`，DN `data/dn/<dn-id>/chunks/`（`--data-dir` 或
`DFS_MDS_DATA` / `DFS_DN_ROOT` 覆盖）；其余端口见 `src/common/config.py`。

## 客户端 CLI（D5/D6）

全局参数写在子命令之后：`--host`（默认 127.0.0.1）、`--mds-port`（8000）、
`--dn1-port`（8001）、`--dn2-port`（8002）、`--name`（决定日志名，默认
`client-cli`）、`--log-dir`（默认 `logs`）、`--cache-dir`（默认项目
`cache/<name>`）、`--cache-ttl`（默认 5 秒）、`--cache-capacity`（LRU 容量，默认 8）、
`--parallel-workers`（分块并行 I/O 线程数，默认 4）、`--user`（默认 root）、
`--groups`（逗号分隔组名）。`mkdir`/`touch` 支持 `--mode`（如 `700`/`0o640`）。
`serve` 另有 `--cache-dir`、`--mds-host`、`--mds-port`（启动后向 MDS 注册失效端点）。

| 子命令 | 用法 | 说明 |
|---|---|---|
| `mkdir` | `mkdir /docs --mode 700 --user alice --groups dev,alice` | 创建目录（可设权限/属主/组） |
| `touch` | `touch /docs/a.txt --mode 640` | 创建空文件（已存在则返回原文件） |
| `write` | `write /docs/a.txt --text "hi"` / `--file local.bin` / 标准输入 | 整文件覆盖写（租约+双副本+并行分块） |
| `read` | `read /docs/a.txt` / `--out local.bin` | 输出到标准输出或保存到本地文件（缓存+并行分块） |
| `rm` | `rm /docs/a.txt` | 删除文件或空目录 |
| `stat` | `stat /docs/a.txt` | JSON 输出 inode 属性（含 owner/group/mode/chunks/replicas） |
| `ls` | `ls /docs` | 列出目录内容 |
| `chmod` | `chmod /docs/a.txt 600` | 修改权限位（属主或 root） |
| `serve` | `serve --name client1 --port 8011` | 客户端 RPC 服务 |
| `ping` | `ping all` | 健康检查 MDS / DN / 客户端 |

示例：

```powershell
python -m src.client.cli mkdir /docs --name client1
python -m src.client.cli write /docs/a.txt --text "hello dfs" --name client1
python -m src.client.cli read /docs/a.txt --name client1
python -m src.client.cli stat /docs/a.txt --name client1
python -m src.client.cli ls /docs --name client1
python -m src.client.cli rm /docs/a.txt --name client1
python -m src.client.cli rm /docs --name client1
```

### 操作日志格式（D6）

每次客户端文件操作追加一行到 `logs/ops-<name>.log`：

```json
{"ts":"2026-12-15T16:45:46.960","pid":45692,"op":"write","file":"/demo/hello.txt","ver":1,"result":"OK","detail":{"bytes":29,"chunks":1}}
```

- 固定字段：`ts`、`pid`、`op`、`file`、`ver`、`result`；`detail` 为附加信息；
- 失败记录：`"result": "ERROR:<错误码>: <信息>"`，`ver` 为 `null`；
- 同时以 `INFO` 级别写入 `logs/<name>.log`。

## 快速开始

```powershell
# 1. 启动 5 个进程（自动健康检查）
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1

# 2. 手动健康检查
python -m src.client.cli ping all

# 3. 端到端演示（D5/D6，自动打印操作日志）
powershell -ExecutionPolicy Bypass -File scripts\demo_d5_d6.ps1

# 4. 停止全部进程
powershell -ExecutionPolicy Bypass -File scripts\stop_all.ps1
```

### D13 故障注入演示（运行中集群）

```powershell
# 杀 dn1（脚本打印 pid 与重启提示）；等待 3s 后 MDS dn_status 判死
powershell -ExecutionPolicy Bypass -File scripts\kill_dn.ps1 -Name dn1
python -c "from src.rpc.client import RPCClient; c=RPCClient('demo','127.0.0.1',8000); print(c.call('dn_status')); c.close()"

# 读已有文件应自动切到 dn2；随后手动重启 dn1 会重新上报 chunk 并补齐待修复副本
python -m src.client.cli read /demo/hello.txt --name client1
python -m src.dn.server --dn-id dn1 --port 8001 --mds-port 8000

# 一键运行 T1-T5 五个故障测试脚本
powershell -ExecutionPolicy Bypass -File scripts\run_t1_t5.ps1
```

## 运行测试

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1
# 等价于
python -m unittest discover -s tests -t . -v
```

当前共 **116 项测试**，覆盖：

- RPC（17）：正常调用、持久连接、大包、远端异常、超时重连、并发、故障延迟/丢包；
- 元数据（23）：命名空间操作、路径规则、错误场景、WAL 回放、快照往返、
  损坏尾部截断、id 续增、update 持久化、副本表更新/删除/WAL 回放/快照恢复、并发创建；
- MDS 端到端（5）：RPC 操作、重启恢复（含未 checkpoint 崩溃）、错误映射、多客户端；
- chunk 存储（15）：往返、空 chunk、覆盖、期望校验和、幂等删除、非法 id、超限、
  重启恢复、sidecar 重建、残留清理、损坏检测、并发；
- DN 端到端（3）：base64 往返、统计、重启恢复、错误映射；
- 客户端端到端（9）：七个操作、二进制多 chunk（64 字节分块）、双副本分布与
  真实落盘核对、覆盖写版本递增与旧 chunk 回收、空文件、操作日志字段、
  失败日志、跨客户端读取、整个集群重启后恢复、CLI 子命令全流程；
- 复制管道（9）：主→从直连管道与 ack、两级 fsync、下游失败回滚主副本、
  非法管道与校验和错误不落盘、客户端双副本写与 MDS 副本表对账、写覆盖时
  副本表更新/删除、次副本宕机时降级写并登记待修复、主副本宕机时写回滚且
  旧版本可读、单副本配置兼容、MDS 重启后副本表恢复；
- 租约（6）：读租约共享与写冲突 `LEASE_BUSY + retry_after`、续约延长 deadline
  与过期回收（T7）、属主校验/幂等释放/非法模式、`commit_write` 校验租约与
  `version+1`、两客户端并发写串行化无死锁（T2）、写失败立即释放租约；
- 客户端缓存（8）：内存/磁盘命中与 `cache/v<ver>/` 布局和命中率日志、
  写后推送失效（T6）、关闭推送后版本号校验兜底、TTL 过期回源刷新、
  客户端重启磁盘复用再遇版本升级（T5）、删除推送失效、磁盘缓存损坏检测
  回源重建、两客户端并发读均成功（T1）；
- 故障容错 T1–T5（5）：并发读、并发写租约串行、杀 DN1 心跳 3 次超时判死与读
  故障切换、DN1 降级写登记待修复后重启上报并自动补齐副本、客户端重启磁盘缓存
  复用与版本校验失效；
- D14 收尾（1）：基本操作日志字段完整性与取值核对（mkdir/touch/write/read/
  stat/ls/rm 的 inode、租约、副本、降级、通知与缓存命中率字段）；
- D15 恢复闭环（4）：读路径发现篡改副本→MDS 上报→从健康副本重建、`repair_now`
  巡检同时修复缺失与校验和损坏副本、DN 重启上报 checksum 不符自动重建、MDS 崩溃
  重启后 `leases.json` 恢复租约且 `pending_repairs` 副本表条目保留并最终补齐；
- Web 控制台（4）：页面/状态/日志与参数校验、文件操作与缓存命中/操作日志、
  两个浏览器客户端写时失效推送、`repair_now` 坏副本修复与故障 API 校验；
- D19 加分项（7）：LRU 内存/磁盘淘汰与重启容量恢复（2）、分块并行上传/下载并发与
  顺序正确性（2）、owner/group/other 权限与 chmod/root/目录遍历（2）、校验和坏副本
  独立重建验证（1）。

## 崩溃恢复验证（手动）

```powershell
# MDS：写数据 → 杀进程 → 重启 → 查询仍在
python -m src.mds.server --port 8000
python -c "from src.rpc.client import RPCClient; c=RPCClient('demo','127.0.0.1',8000); c.call('mkdir', path='/demo'); c.call('create', path='/demo/a.txt'); c.close()"
# 杀掉 MDS 进程后重启，再执行：
python -c "from src.rpc.client import RPCClient; c=RPCClient('demo','127.0.0.1',8000); print(c.call('stat', path='/demo/a.txt')); print(c.call('ping')); c.close()"
```

DN 同理：`put_chunk` → 杀 DN → 重启 → `get_chunk` 成功，`chunks/` 下 `.dat`
与 `.meta.json` 均保留。客户端库层另有自动化测试
`test_data_and_metadata_survive_cluster_restart` 覆盖整个集群重启。

## 故障注入（实验用）

| 环境变量 | 含义 | 示例 |
|---|---|---|
| `RPC_FAULT_DELAY_MS` | 每个请求固定延迟 | `200` |
| `RPC_FAULT_JITTER_MS` | 随机附加延迟上限 | `100` |
| `RPC_FAULT_DROP_RATE` | 丢包概率 | `0.1` |
| `RPC_FAULT_DROP_METHODS` | 仅对指定方法丢包（逗号分隔） | `ping,echo` |
| `RPC_FAULT_SEED` | 固定随机种子，保证可复现 | `42` |

丢包模拟：服务端不返回响应并关闭连接，客户端抛 `RPCConnectionError`，
下次调用自动重连。

## 当前已知限制

- 双副本写仅在“次副本失败且主副本仍可达”时降级为单副本写并登记待修复；
  若主副本宕机则写请求仍失败并回滚（不自动改投其他节点）；待修复副本依赖
  DN 重启后上报 `report_chunks` 触发补齐，若 DN 永不恢复则长期处于 degraded；
- 降级写时若下游实际已写入但 ack 丢失，reconcile 会通过幂等 `put_chunk` 覆盖
  修复，不校验已存在的残留副本；
- 坏副本修复由读路径 `report_bad_replica`、DN 重启 `report_chunks` 或手动
  `repair_now`/`scrub_chunks` 触发，尚无周期性后台全量巡检；若某 chunk 的全部
  副本同时丢失/损坏则无健康源可重建，保持 degraded/pending 等待人工恢复；
- DN 心跳检测基于时间阈值（间隔 x 丢失次数），不是逐次请求计数；网络抖动超过
  阈值会被判死（随后心跳恢复即复活并重新上报）；MDS 重启后租约通过
  `data/mds/leases.json` 恢复，客户端失效注册表仍为内存态需重新注册，DN 心跳
  重新登记并上报清单；
- 租约过期仅在读写路径的 `open` 与释放/续约时强制，`rm/delete` 暂不参与租约
  冲突；客户端自动重试 `LEASE_BUSY` 最长等待 `lease_wait_timeout`（默认 5s）；
- 缓存 TTL 从写入缓存时起算，不做滑动续期；D19 已实现容量受控的 LRU（按条目数
  默认 8，内存超限淘汰并清磁盘，磁盘旧条目按需清理），未实现 LFU/字节容量上限；
  缓存目录按客户端名共享，跨集群数据目录复用前需清理 `cache/`；
- 缓存失效推送是尽力而为：推送失败不影响已提交的元数据，客户端靠打开时版本
  校验与 TTL 兜底；客户端已退出或 MDS 重启后未重新注册的端点在下次打开时自然
  因版本不一致失效；
- 整文件覆盖写：每次写入产生全新 chunk，旧 chunk 在提交后删除；
- 主副本转发失败后仅回滚本地副本，下游若已写入但 ack 丢失，由客户端清理
  尽力删除（客户端也失败时可能留下未被元数据引用的孤儿 chunk）；
- MDS 单点（题目允许，与 GFS 一致）；
- D19 权限为课程级 POSIX 9 位模型（属主/组/其他 + root 绕过，组名字符串，无真实
  鉴权/ACL/SUID/sticky，`update` 管理接口不受权限检查）；并行 I/O 默认 4 线程、每线程
  独立 RPC 连接，chunk 数少时自动顺序；未实现 `rename`、目录递归删除。

## D15–D20 验证、演示与打包入口

```powershell
# 全量测试（116 项）
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1

# T1-T9 全量故障/恢复矩阵（固定随机种子 42）
powershell -ExecutionPolicy Bypass -File scripts\run_matrix_t1_t9.ps1

# 真实多进程测试（独立 MDS/DN/CLI 子进程，覆盖 T1-T4）
python scripts\multiprocess_test.py

# D19 加分项独立测试
python -m unittest -v tests.test_bonus_lru tests.test_bonus_parallel_io tests.test_bonus_permissions tests.test_bonus_checksum_repair

# 手动故障注入演示
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1
powershell -ExecutionPolicy Bypass -File scripts\kill_dn.ps1 -Name dn1

# 生成提交压缩包（学号_姓名.zip）
powershell -ExecutionPolicy Bypass -File scripts\package.ps1 -StudentId "你的学号" -Name "你的姓名"
```

- 测试矩阵与截图清单：`docs/test_report.md`；
- 实验报告核心章节：`docs/report.md`；
- 加分项细节：`docs/bonus.md`；
- AI 使用说明与反思：`docs/ai_usage.md`；
- 演示彩排：`docs/demo_rehearsal.md`；
- PDF 要求逐项检查：`docs/compliance_checklist.md`；
- 真实多进程测试脚本（PDF 要求的本地多进程脚本）：`python scripts\multiprocess_test.py`；
- D1–D20 全部完成，可按学校模板排版报告并打包提交。
