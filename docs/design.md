# 设计文档

> 状态：D1–D20 全部完成并收尾（第一周骨架/持久化/基本操作；第二周双副本管道、
> 副本表、租约、缓存、心跳/降级写/修复、T1–T5、D14 收尾；第三周 D15 恢复闭环与
> MDS 重启租约恢复、D16 T1–T9 矩阵测试报告、D17–D18 实验报告核心章节、D19 加分项
> LRU/并行读写/权限/校验和修复、D20 打包与演示/AI 说明），另提供可选本地 Web
> 操作控制台（`src/web/`）。

## 1. 系统架构

五进程拓扑（MDS + 2 DN + 2 Client），节点间全部通过自研 RPC（TCP）通信，
元数据与文件数据分离存储：

```
+----------------+   RPC    +---------------------------------------+
|  client CLI    |--------->|  MDS (8000)                           |
|  / client1 2   |          |  命名空间 / inode / WAL / 快照         |
|                |          |  租约（D10）/ 副本表（D12）            |
+-------+--------+          +---------------------------------------+
        | RPC
        v
+---------------------+        +---------------------+
|  dn1 (8001)         |        |  dn2 (8002)         |
|  chunk 存储 + 校验和 |        |  chunk 存储 + 校验和 |
+---------------------+        +---------------------+
```

| 组件 | 代码 | 职责 |
|---|---|---|
| RPC 框架 | `src/rpc/` | 分帧、线程池服务端、客户端重连、故障注入 |
| MDS | `src/mds/` | 命名空间与元数据、副本表、租约、客户端失效注册表、DN 心跳成员表与修复编排，WAL + 快照持久化 |
| DN | `src/dn/` | chunk 落盘、SHA-256 校验、重启恢复、主从复制管道、心跳上报、repair 复制源 |
| Client | `src/client/` | 文件操作编排、chunk 切分/管道上传/降级写/校验、缓存与失效监听、操作日志 |
| Web 控制台（可选） | `src/web/` | 标准库 HTTP 服务 + 单页 HTML：集群状态、文件操作、缓存/日志展示、DN 故障注入与修复巡检 |

## 2. 进程与端口

| 进程 | 端口 | 入口 |
|---|---|---|
| MDS | 8000 | `python -m src.mds.server` |
| DN1 / DN2 | 8001 / 8002 | `python -m src.dn.server --dn-id dn1/dn2 --mds-port 8000`（心跳线程默认 1s） |
| client1 / client2 | 8011 / 8012 | `python -m src.client.cli serve --name client1/2` |

## 3. 接口设计

### 3.1 RPC 框架（D1）

- 帧格式：4 字节大端长度 + UTF-8 JSON，单帧上限 32MB；
- 服务端：`ThreadingTCPServer`，每连接一个线程，持久连接可连续收发；
- 客户端：单连接 + 锁；调用失败（超时/断连/丢包）关闭连接，下次调用自动重连；
- 错误语义：`RPCConnectionError`、`RPCTimeoutError`、`RemoteError(code, message, traceback, details)`；
  处理函数可设置 `wire_code` 作为客户端看到的错误码（如 `LEASE_BUSY`），并可附带 JSON `details`
  （如 `retry_after`）；
- 生命周期钩子：`add_shutdown_hook` 让 MDS 在 `stop()` 时关闭租约清扫线程；
- 故障注入：服务端执行 handler 前按 `FaultConfig` 注入延迟/丢包（丢包 = 直接关连接）。

### 3.2 MDS RPC（D2–D3，已实现）

| 方法 | 参数 | 说明 |
|---|---|---|
| `ping` / `echo` | - / `text` | 健康检查（ping 带 seq、inode 数） |
| `mkdir` | `path, mode=0o755` | 创建目录（父目录必须存在） |
| `create` | `path, mode=0o644` | 创建空文件 |
| `delete` | `path` | 删除文件或空目录，禁止删根 |
| `stat` | `path` | inode 属性（id/size/version/mtime/chunks…） |
| `list` | `path="/"` | 目录项列表，按名称排序 |
| `update` | `inode_id, fields` | 修改文件属性（size/version/chunks/mtime/mode），同步更新副本表 |
| `replica_table` | - | 返回全部 chunk 副本表条目（D8–D9） |
| `get_replicas` | `chunk_id` | 查单个 chunk 的副本位置、主副本与版本（D8–D9） |
| `open` | `path, mode="r"\|"w", client_id, ttl=None` | 获取读/写租约并返回最新 inode、version 与 chunks（D10） |
| `renew_lease` | `lease_id, client_id=None, ttl=None` | 续约，重置 deadline（D10） |
| `release_lease` | `lease_id, client_id=None` | 幂等释放；未知/过期返回 `released=false`（D10） |
| `list_leases` / `sweep_leases` | `inode_id=None` / - | 查看活跃租约 / 主动清扫过期租约（D10） |
| `commit_write` | `file_id, version, chunks, lease_id, client_id` | 校验写租约与 `version=current+1`，version+1 提交、释放租约并广播失效（D10–D11） |
| `register_client` / `unregister_client` / `list_clients` | `client_id, host, port` / `client_id` / - | 失效端点注册表（D11） |
| `heartbeat_dn` | `dn_id, host, port, chunks, total_bytes` | DN 心跳登记/续活，返回 `needs_report`（D12） |
| `report_chunks` | `dn_id, chunks[]` | DN 启动/恢复后上报 chunk 清单，返回 reconciled summary 并触发修复（D12） |
| `dn_status` | `dn_id=None` | 查询全部/单个 DN 的 alive/dead/misses/reported 状态（D12） |
| `pending_repairs` / `repair_now` | - / `scrub=True` | 查看待修复降级副本 / 触发一次对账；默认同时 verify+重建坏副本（D12/D15） |
| `scrub_chunks` | - | 对副本表全部存活副本执行 `verify_chunk` 并修复 bad/missing（D15） |
| `report_bad_replica` | `chunk_id, dn_id, reason` | 读路径上报坏副本：移入 pending 并立即从健康副本重建（D15） |
| `repair_history` | `limit=100` | 返回修复历史事件 `detected_bad_replica/repaired/repair_failed`（D15） |
| `checkpoint` | - | 立即写快照并清空 WAL |

路径规则：绝对路径；折叠 `//` 与 `.`；拒绝 `..`；名称 ≤255 字节。
错误码（类名）：`InvalidPathError`、`NotFoundError`、`AlreadyExistsError`、
`NotADirectoryError`、`IsADirectoryError`、`DirectoryNotEmptyError`、
`VersionConflictError`、`LeaseNotFoundError`、`LeaseOwnershipError`、`LeaseModeError`、
`InvalidLeaseModeError`；租约冲突专用 **`LEASE_BUSY`**，`details` 含
`{retry_after, inode_id, mode, holders[]}`。

### 3.3 DN RPC（D4，已实现）

chunk 正文以 base64 字符串经 JSON 传输。

| 方法 | 参数 | 说明 |
|---|---|---|
| `ping` | - | 角色、dn_id、pid、chunk 数、总字节数 |
| `put_chunk` | `chunk_id, data, checksum=None, pipeline=None` | 本地写 + fsync + 校验后按 `pipeline` 转发下游，等待下游 ack 再确认 |
| `get_chunk` | `chunk_id` | 读出并校验，返回 `data`（base64） |
| `delete_chunk` | `chunk_id` | 幂等删除 |
| `stat_chunk` | `chunk_id` | chunk 元数据 |
| `list_chunks` | - | 全部 chunk 元数据（按 id 排序） |
| `inventory` | - | 数量与总字节数 |
| `verify_chunk` | `chunk_id` | 重算磁盘 checksum，返回 `present/ok/reason/expected/actual/size`（D15） |
| `replicate_chunk` | `chunk_id, target={dn_id,host,port}` | 读取本地 chunk（校验和），推送到目标 DN 供修复补齐（D12） |

`put_chunk` 的回复在 chunk 元数据（`chunk_id/size/checksum/created`）之外增加：
`dn_id`（本节点）、`replicas`（按主→从 ack 顺序的节点链）、`fsynced`（本节点
是否完成 fsync）。`pipeline` 是下一跳列表：每个 hop 为
`{"dn_id","host","port"}`，由 `src/dn/replication.py` 归一化与校验。

错误码：`InvalidChunkIdError`、`ChunkNotFoundError`、`ChecksumMismatchError`、
`ChunkTooLargeError`、`InvalidChunkDataError`、`ReplicationError`（下游转发/ack
失败）、`InvalidPipelineError`（管道参数非法）。（RPC 错误码沿用处理函数异常类名。）

### 3.4 客户端 API / CLI（D5/D10/D11，已实现）

`DFSClient`：`mkdir / touch / write / read / rm / stat / ls`，另有 `cache_stats()`；
构造参数含 `replicas`、`cache_dir`、`cache_ttl`、`client_id`、`lease_ttl`、
`lease_wait_timeout`、`register_push`（默认开启 MDS 推送失效）；
CLI 子命令同上，另有 `serve`、`ping`。全局参数：`--host`、`--mds-port`、
`--dn1-port`、`--dn2-port`、`--name`、`--log-dir`、`--cache-dir`、`--cache-ttl`；
`serve` 额外支持 `--cache-dir`、`--mds-host`、`--mds-port` 并向 MDS 注册失效端点。

### 3.5 本地 Web 控制台（可选，`src/web/`）

启动：`python -m src.web.server [--port 8080] [--bind-host 127.0.0.1] [--host 127.0.0.1 --mds-port 8000 --dn1-port 8001 --dn2-port 8002] [--cache-dir CACHE_DIR] [--log-dir LOG_DIR] [--pids-file ...]`；
默认仅本机访问，标准库 `ThreadingHTTPServer` + 单页 `index.html`，无外部依赖。
后端 `ConsoleBackend` 维护按客户端名池化的长连接 `DFSClient`（每个名字独立
`cache/<name>` 与失效监听，可用于同页演示 web1/web2 写后失效推送）。

| 方法/路径 | 参数 | 说明 |
|---|---|---|
| `GET /` | - | 单页控制台 HTML |
| `GET /api/status` | - | MDS ping、DN 心跳监控、DN/TCP ping、租约、pending_repairs、repair_history、replica_table、web 客户端缓存统计；MDS 不可达时返回 errors 与空值 |
| `GET /api/replicas` / `/api/repairs` | - | 副本表 / 待修复+修复历史 |
| `GET /api/ls` / `/api/stat` / `/api/read` | `path, client` | 文件操作（read 返回 UTF-8 内容/大小/是否二进制） |
| `GET /api/ops` | `client, limit` | 读取 `logs/ops-<client>.log` 尾部 JSON 条目 |
| `GET /api/logs` | `component, limit` | 读取 `logs/<component>.log` 尾部（白名单正则、拒绝 `..`） |
| `POST /api/mkdir` / `/api/touch` / `/api/write` / `/api/rm` | `{path, content, client}` | 文件操作，全部经 `DFSClient`（租约/副本/缓存/操作日志） |
| `POST /api/repair_now` | `{}` | 调 MDS `repair_now(scrub=True)` 巡检修复 |
| `POST /api/kill_dn` / `/api/start_dn` | `{name}` | 基于 `run/pids.json` / `taskkill` / `subprocess.Popen` 杀或重启本机 DN |

错误响应统一 `{ok:false,error:{code,message,details?}}`（RemoteError/ClientError→400，
RPC 连接错误→502，未知→500）；前端展示 DN 心跳状态、修复事件、缓存命中率、
操作日志与服务日志，并提供“杀 DN / 重启 DN / 触发巡检修复”按钮。

## 4. 元数据模型（D2–D3）

`Inode` 字段：

```
id, name, parent_id, kind(dir|file), mode,
size, version, mtime, ctime, chunks[]
```

- 根目录固定 `id=1`、`name=""`、`parent_id=0`；
- `parent_id -> {name: inode_id}` 子项索引常驻内存，启动时由 inode 列表重建；
- 文件 `chunks` 元素：`{index, chunk_id, size, checksum, replicas[]}`；
- `version` 在写入提交时单调递增（`update` 拒绝回退）。

## 5. 一致性模型声明（D7 定稿）

| 层面 | 模型 | 依据 |
|---|---|---|
| 元数据（命名空间、size、version、chunks 列表） | **强一致（线性一致）** | 单一 MDS + `RLock` 串行化所有变更，`update`/`commit_write` 提交后才返回；客户端后续 `stat/read` 立即可见 |
| 文件数据 | **close-to-open 一致性** | 写管道要求主/从副本均 fsync 并 ack 后才提交元数据；次副本失败时降级写仅主副本并标记 `pending_replicas`（可观察的持久性降低，DN 恢复后自动补齐）；每次 `read` 通过 `open(r)` 向 MDS 校验最新版本，未命中/版本不符/TTL 过期则回源 DN 并按副本顺序读，副本失败自动切下一副本；MDS 在写/删除后推送失效 |
| 并发写 | **租约串行化** | `open(w)` 获取独占写租约，与任何读/写租约冲突返回 `LEASE_BUSY + retry_after`；`commit_write` 校验写租约且 version 必须等于 `current+1`，成功后版本单调 +1 |
| 并发读 | **读租约共享** | 多个 `open(r)` 可同时持有；与活跃写租约冲突；读完即释放，长写按 TTL/2 续约 |
| 失败语义 | 已确认的操作不丢 | 元数据：WAL fsync 后返回；数据：chunk fsync + sidecar 原子替换后才提交元数据；写失败清理新副本并释放租约 |

缓存一致性机制（D11 已实现）：写时失效为主 + 打开时版本号校验兜底 + TTL 兜底。
当前租约和客户端失效注册表为 MDS 内存态，MDS 重启后清空；客户端续约失败会重新
`open`，失效端点在下一次操作时重新注册。

## 6. 持久化与恢复

### 6.1 MDS WAL 与快照

- 每次变更一条 WAL 记录：`{seq, ts, op, ...}`，`op ∈ {mkdir, create, delete, update}`；
- 追加写入 `wal.log` 并 `flush + fsync` 后才返回成功；
- `snapshot.json` 保存 `{version, seq, next_inode_id, inodes[]}`，临时文件 + `os.replace` 原子写入；
- checkpoint 后清空 WAL；每 100 次变更自动 checkpoint；关闭时 checkpoint。

启动恢复：

```
load snapshot ──> 恢复 inode 树与 children 索引
      │
      ├── 无快照：初始化根目录
      ▼
replay wal.log 中 seq > snapshot.seq 的记录
      │  单条记录非法：记错误日志并跳过
      │  尾部 JSON 损坏：截断到最后一个完整记录
      ▼
有回放或首次启动 ──> 立即 checkpoint（写快照 + 清空 WAL）
```

### 6.2 DN chunk 存储

```
data/dn/<dn_id>/chunks/
    <chunk_id>.dat            # chunk 原始字节
    <chunk_id>.meta.json      # {"chunk_id", "size", "checksum", "created"}
```

写入：校验 id/大小 → 计算 SHA-256 → 校验期望值 → 写临时文件 fsync →
`os.replace` → 原子写 sidecar（同样 fsync）→ 更新内存索引。
读取：读全量字节 → 重算 SHA-256 → 与 sidecar 不符抛 `ChecksumMismatchError`
（不改写记录的校验和，避免把损坏“洗白”）。
重启恢复：以 `.dat` 为准重建索引；sidecar 缺失/大小不一致则按文件重算并重写；
清理 `.tmp-*` 与孤立 sidecar。

复制管道（D8–D9）：

```
client ──put_chunk(pipeline=[secondary,...])──> primary
primary:  本地落盘 + SHA-256 + fsync
          └─forward put_chunk(剩余 pipeline)──> secondary
secondary: 本地落盘 + SHA-256 + fsync ──ack{replicas:[secondary]}──> primary
primary:  合并 ack，回 client{replicas:[primary, secondary], fsynced:true}
```

- 每一跳都完成本地 fsync 与校验后才向上游 ack（两级 fsync），客户端只有在
  主副本汇总了全部下游 ack 后才提交元数据；
- 任一转发/ack 失败：主副本删除本地刚写入的 chunk 并抛 `ReplicationError`；
  客户端同样清理所有已规划副本，元数据保持旧版本；
- 读路径按 `chunks[].replicas` 顺序尝试，某个副本连接失败或校验不符则切下
  一副本（D8–D9 已有雏形，D12/D13 正式纳入故障测试）。

### 6.3 客户端写入/读取流程（D5–D11）

写入 `write(path, data)`：

1. 注册失效端点（如尚未注册）；`stat` 文件，不存在则 `create`（并发 `AlreadyExists`
   视为成功）；存在且为目录 → 报错；
2. `open(path, "w", client_id)` 获取独占写租约；`LEASE_BUSY` 时按
   `min(max(retry_after, 0.01), 0.1)` 轮询重试，最长 `lease_wait_timeout`（默认 5s）；
   成功响应给出最新 inode（version 与 chunks）；
3. `new_version = version + 1`；按 `chunk_size` 切块（空文件 0 块）；
4. 每块计算 SHA-256，chunk_id = `c{inode}-v{version}-i{index}`，
   副本列表 `replicas = rotate(sorted(dn_ids), (inode+index) % n)[:R]`，
   `R = DEFAULT_REPLICATION = 2`；`replicas[0]` 为主副本，其余生成 `pipeline`；
5. 只向主副本 `put_chunk`，携带 `pipeline`；校验回复的 `replicas` 与计划一致；
   上传过程中若距上次续约超过 `ttl/2` 则 `renew_lease`；若主副本返回
   `ReplicationError`（主副本已回滚本地副本）且主副本仍可达，则降级为
   `pipeline=[]` 只写主副本，chunk 记录 `replicas=[primary]` 与
   `pending_replicas=[其余计划副本]`；其它失败则把该 chunk 及此前已上传 chunk
   在所有规划副本上尽力删除、释放租约并报错（元数据不变）；
6. 全部 chunk 均获双副本 ack 后调用
   `commit_write(inode_id, new_version, chunks, lease_id, client_id)`：
   MDS 校验写租约与 `version == current+1`，WAL 提交并刷新副本表，自动释放租约，
   再广播缓存失效；若提交阶段发生传输层歧义（超时/断连）则保留已上传 chunk，避免
   破坏可能已提交的文件；
7. 提交成功后尽力删除旧版本 chunks（含其全部副本）；记录操作日志（含通知客户端数）。

读取 `read(path)`：

1. `open(path, "r", client_id)` 取读租约与最新 inode（打开时版本校验，`LEASE_BUSY`
   同样有界重试）；关闭前 `release_lease`（异常路径也释放）；
2. 查缓存 `(canonical_path, inode_id, version)`：内存命中或磁盘 `v<version>` 命中
   （校验 size/SHA-256 且未超 TTL）直接返回；
3. 未命中则按 `index` 逐块向首选副本请求 → 失败/校验不符切下一副本 → 拼接并核对
   总大小 → 写入内存与磁盘缓存；
4. 操作日志记录 `cache=hit/miss`、`cache_source`、`cache_reason`、
   `cache_hits/cache_misses/cache_hit_rate`。

删除 `rm(path)`：`stat` 记录旧 chunks → MDS `delete`（副本表移除 + 向已注册客户端
广播失效）→ 尽力删除 DN 上 chunk（按 `chunks[].replicas` 逐个副本）→ 本地清理缓存
→ 记日志。

### 6.4 MDS 副本表（D8–D9）

`MetadataStore` 维护 `chunk_id -> 副本条目` 索引：

```json
{"chunk_id":"c2-v1-i0","inode_id":2,"version":1,"index":0,
 "size":1024,"checksum":"...","primary":"dn1","replicas":["dn1","dn2"],
 "pending_replicas":[],"state":"healthy"}
```

- `update` 提交新 `chunks` 时按 inode 替换条目；`delete` 删除文件时清空该 inode 条目；
- 降级写 chunk 的 `replicas` 为实际 ack 的副本、`pending_replicas` 为待补副本，
  条目 `state="degraded"`；`MetadataStore.pending_repairs()` 返回所有未完成集合；
- `update_chunk_replicas(chunk_id, replicas, pending_replicas)` 用于修复完成后
  更新副本列表并清除待修复标记（写一条 WAL `update` 记录，不改 version/mtime）；
- 快照仍只持久化 inode（chunks 内嵌 `replicas` 与可选 `pending_replicas`）；启动
  加载快照并回放 WAL 后由 inode 重建副本表，因此副本表与元数据恢复走完全相同的路径；
- 对外通过 `replica_table()` / `get_replicas(chunk_id)` / `pending_repairs()` 查询。

### 6.5 租约状态机（D10，`src/mds/leases.py`）

```
                 acquire(r/w)                renew (ttl reset)
   (none) ──────────────────────> ACTIVE ──────────────────────┐
      ^                              │  ▲                        │
      │ release / expiry             │  │ renew (expired fails)  │
      └──────────────────────────────┘  └────────────────────────┘
                                     │
                                     ├─ release(owner) ──> (none)
                                     ├─ deadline reached ─> lazy/background sweep ─> (none)
                                     └─ open/commit with conflicting mode/owner
                                              └─ LeaseBusyError / LEASE_BUSY + retry_after
```

- `r` 共享：`open(r)` 只与同 inode 的 `w` 冲突；`w` 独占：与同 inode 的任何活跃
  读写租约冲突；冲突时 `retry_after` 取冲突租约剩余 deadline 的最大值；
- 内部 `expires_mono = acquired_mono + ttl` 使用 `time.monotonic()`；对外回报
  `expires_in` 与墙钟 `expires_at`；所有操作前都先惰性清扫过期租约，MDS 另启动
  后台清扫线程（`LEASE_SWEEP_INTERVAL`，默认 0.5s），`server.stop()` 钩子停止；
- `renew_lease` 延长 deadline 并要求 owner 匹配；过期/未知返回 `LeaseNotFoundError`；
  `release_lease` 幂等（未知/已过期返回 `released=false`）；
- `commit_write` 需持有同 inode 的 `w` 租约、owner 匹配、版本恰为 `current+1`；
  成功后释放租约；失败（如 `VersionConflictError`）租约由客户端 `finally` 释放；
- 客户端写租约在 `_open_with_retry` 抛出最后一个 `LEASE_BUSY`（超过等待上限）前
  不会持锁，因此不会与其他客户端形成循环等待；写失败立即释放，避免 T7 的永久阻塞。

### 6.6 客户端缓存与失效（D11，`src/client/cache.py`）

```
<client cache root>/
    v<version>/
        inode-<inode_id>.bin     # 文件字节
        inode-<inode_id>.json    # {path, inode_id, version, size, checksum, cached_at}
```

- 读路径每次先 `open(r)` 得到最新 version；查找键为
  `(canonical_path, inode_id, version)`；内存 `dict[path]` 命中 source=memory，
  否则加载磁盘当前版本 file+meta 并校验 size/SHA-256，命中 source=disk；
- 未命中原因：`cold`、`version_mismatch`（内存条目版本落后）、`ttl_expired`
  （内存/磁盘超过 `cache_ttl`，默认 5s）、`corrupt_cache`（磁盘校验失败，删除并回源）；
- 写入缓存：内存立即生效；磁盘先写 `v<version>/inode-<id>.bin` 临时文件原子
  `os.replace`，再写 `.json`，并清理同 inode 的旧版本目录条目；
- 写时失效：MDS `commit_write` / 删除文件后，遍历 `ClientRegistry` 端点并调用
  `invalidate(file_id, path, version)`（短超时 1s，失败仅记录不影响已提交元数据）；
  客户端收到后清除匹配 inode 的全部内存条目与所有 `v*/inode-<id>.*` 文件；
  写入者提交成功后若未注册也主动清理本地缓存；
- 版本校验兜底：即使失效推送丢失，下一次 `open` 返回的 version 与缓存不符即淘汰；
- TTL 兜底：即使 MDS 版本未变且失联/推送丢失，超过 TTL 的条目也会回源 DN 刷新；
- 每个 `DFSClient` 用一个临时端口 RPC 接收失效，`register_client` 注册
  `{client_id, host, port}`，关闭时 `unregister_client`；`serve` 进程同样注册并
  清理其共享磁盘缓存目录；
- 命中率日志：读操作日志 `detail` 附 `cache/cache_source/cache_reason` 与累计
  `cache_hits/cache_misses/cache_hit_rate`；关闭时组件日志输出 cache summary。

### 6.7 心跳监控、降级写与副本修复（D12）

```
DN1 ──heartbeat_dn(host,port,chunks,total)──> MDS DNMonitor
DN2 ──heartbeat_dn(...)────────────────────>      │ every interval (1s)
MDS monitor thread: elapsed >= interval * miss_limit (3)
                     -> status = dead, needs_report = True (WARNING log)

client write chunk (primary dn2, secondary dn1):
  primary put_chunk(pipeline=[dn1]) -> ReplicationError (primary rolled back)
  client retry primary put_chunk(pipeline=[]) -> ack [dn2]
  commit_write(chunks=[{replicas:[dn2], pending_replicas:[dn1]}])
    -> replica table state=degraded, pending_repairs count=1

DN1 restart:
  DNStore recovers chunks -> heartbeat_dn -> reply needs_report=True
  report_chunks(dn1, chunks[]) -> MDS compares table:
      reported / expected / missing / extra / checksum_mismatches
  RepairManager.reconcile():
      source dn2.replicate_chunk(chunk_id, target=dn1)
        -> dn2 get_chunk (verify checksum) -> RPC put_chunk to dn1 (fsync)
      store.update_chunk_replicas(chunk_id, [dn2, dn1], pending=[])
      -> replica table state=healthy, pending_repairs count=0
```

- `DNMonitor` 用单调时钟 `last_seen` 计算 `misses=int(elapsed/interval)`（封顶
  miss_limit），超过阈值转 dead；心跳/复活更新 endpoint，dead 状态保留但不计入
  `alive`；`snapshot()` 给出 `interval/miss_limit/dns/alive/dead`；
- DN 心跳由 `build_server(..., mds_port=...)` 启动（入口参数
  `--mds-host/--mds-port/--heartbeat-interval`），连接失败自动重连并重置上报标志；
  `server.stop()` 钩子停止线程；
- `report_chunks` 只做清单对账并把 `missing/mismatches` 记入结果与日志，随后调用
  `RepairManager.reconcile()` 尝试所有 pending 修复：目标或源死亡则保留 pending
  并记录 failed，源 chunk 校验失败则尝试下一个存活源；
- 修复完成后通过持久化更新 chunks 的 `replicas` 并移除 `pending_replicas`，读路径
  后续按新副本顺序访问，副本表与 inode 元数据保持一致；
- 故障测试 T1–T5 位于 `tests/test_t1_*.py` … `tests/test_t5_*.py`，共享
  `tests/fault_harness.py`（心跳 0.15s、miss_limit=3），`scripts/kill_dn.ps1`
  对运行中集群注入 DN 进程故障；
- D15 起，`report_chunks` 中 `missing` / `checksum_mismatches` 会调用
  `RepairManager.mark_bad_replica` 把坏副本移入 `pending_replicas` 再执行
  `reconcile()`；DN 上报时通过 `verify_chunk` 发送实际 checksum，故重启前被
  篡改（甚至同长度）的副本也会被识别并覆盖重建。

### 6.8 操作日志格式（D6/D11）

`logs/ops-<name>.log`，每行一个 JSON：

```json
{"ts":"...","pid":123,"op":"write","file":"/a.txt","ver":1,"result":"OK",
 "detail":{"inode":2,"lease_id":"L1a2b3c4d5e6f","bytes":29,"chunks":1,
           "replicas":2,"notified":2,"invalidation_failed":0,
           "degraded":false,"pending_repairs":0}}
{"ts":"...","pid":123,"op":"read","file":"/a.txt","ver":1,"result":"OK",
 "detail":{"inode":2,"bytes":29,"chunks":1,"cache":"hit",
           "cache_source":"memory","cache_reason":null,"cache_hits":1,
           "cache_misses":1,"cache_hit_rate":0.5,"cache_memory_hits":1,
           "cache_disk_hits":0,"cache_stores":1}}
{"ts":"...","pid":123,"op":"rm","file":"/a.txt","ver":1,"result":"OK",
 "detail":{"inode":2,"kind":"file","chunks":1,"chunk_copies":2,
           "notified":1,"invalidation_failed":0}}
```

固定字段 `ts, pid, op, file, ver, result`；失败为 `ERROR:<code>: <msg>`。
读日志中的 `cache=(hit|miss)`、`cache_source=(memory|disk|dn)`、`cache_reason`
及命中率字段用于验证缓存一致性和统计缓存命中率。

### 6.9 D14 收尾修复与日志字段

- 关闭顺序：MDS/DN 的 `main()` 在 `finally` 中先 `server.stop()`（停止 RPC
  服务、租约清扫、DN 监控与心跳线程）再执行 checkpoint/store.close，杜绝
  后台线程访问已关闭 store 的竞态；
- 缓存兜底：当前版本磁盘元数据缺失时扫描旧版本残留并清理，若存在则
  `cache_reason="version_mismatch"`，并删除空 `v*/` 目录；
- 日志字段：`mkdir(inode,mode)`、`touch(inode,size,created)`、`stat(inode)`、
  `mkdir/ls/stat` 保留既有 detail；`write(inode,lease_id,bytes,chunks,replicas,
  notified,invalidation_failed,degraded,pending_repairs)`；`read` 追加 cache
  命中率与 memory/disk 命中/写入次数；`rm(inode,kind,chunks,chunk_copies,
  notified,invalidation_failed)`；
- D14 专项测试 `tests/test_d14_operation_logs.py` 对每个基本操作的 detail
  字段与取值逐一断言；第二周收尾以全量测试全绿为验收凭证。

### 6.10 D15 恢复闭环与 D16 测试矩阵

- 完整性校验：`DNStore.verify_chunk(chunk_id)` 重算 .dat 的 SHA-256 与 sidecar
  `size/checksum` 对比，返回 `reason ∈ {missing, size_mismatch,
  checksum_mismatch}`；DN RPC `verify_chunk` 暴露该能力；
- 坏副本发现与修复路径：
  1. **读路径**：`DFSClient._fetch_chunk` 捕获 `ChecksumMismatchError` 或 reply
     校验和不符 → MDS `report_bad_replica(chunk_id, dn_id, reason)` →
     `mark_bad_replica`（`MetadataStore.mark_chunk_pending` 把该 DN 从
     `replicas` 移至 `pending_replicas` 并写 WAL）→ `reconcile()` 让健康源 DN
     经 `replicate_chunk` 覆盖坏副本 → `update_chunk_replicas` 恢复 healthy；
  2. **DN 重启上报**：心跳线程上报前对本地每个 chunk 执行 `verify_chunk` 并发送
     实际 checksum；MDS `report_chunks` 对比副本表得到 `missing/extra/
     checksum_mismatches`，对坏项 `mark_bad_replica` 后对账修复；
  3. **主动巡检**：`RepairManager.scrub()` 遍历副本表存活副本调用 `verify_chunk`，
     收集 `detected` 后标记并 `reconcile()`；`repair_now` / `scrub_chunks` RPC
     触发（`repair_now(scrub=False)` 仅重试 pending）；
- 修复证据：`RepairManager` 在内存保留有界 `history`（上限 500），记录
  `detected_bad_replica`（chunk_id/dn_id/reason/source/expected/actual/剩余副本）、
  `repaired`（chunk_id/source/target/checksum/reason）、`repair_failed`；
  MDS 日志 `mds.repair` 同步输出 WARNING/INFO 行，RPC `repair_history` 可查；
- MDS 重启租约恢复：`LeaseManager(state_path=data/mds/leases.json)` 在
  acquire/renew/release/过期清扫时原子写 `{version,saved_at,leases[]}`
  （临时文件 + fsync + `os.replace`）；启动加载时用墙钟 `expires_at` 计算剩余
  TTL 并换算回单调 deadline，丢弃已过期项；`pending_replicas` 与副本表随 inode
  chunks 持久化，MDS 崩溃重启后由快照 + WAL 回放恢复；
- RPC 服务端停止时关闭所有已接受连接（`RPCServer._close_connections`），避免
  测试/重启场景旧连接幽灵服务；`serve_forever` 维持监听关闭与钩子执行；
- D16：`scripts/run_matrix_t1_t9.ps1` 固定 `RPC_FAULT_SEED=42`、
  `PYTHONHASHSEED=42` 依次运行 T1–T9 目标；`docs/test_report.md` 记录矩阵、
  分类统计、复现命令、日志摘录与截图清单。

### 6.11 D19 加分项扩展与 D20 收尾

- **LRU 缓存替换**：`ClientCache` 内存由 `OrderedDict` 维护 LRU 顺序，容量
  `cache_capacity` / `DFS_CACHE_CAPACITY`（默认 8，最小 1）；命中/写入/磁盘回填
  `move_to_end`，超过容量 `popitem(last=False)` 淘汰最久未用条目并调用
  `_delete_disk_all_versions` 删除其磁盘版本，累计 `lru_evictions` 并写入读日志
  `cache_lru_evictions`；详见 `docs/bonus.md`。
- **分块并行读写**：`DFSClient` 持有惰性 `ThreadPoolExecutor(max_workers=
  parallel_workers)`（默认 `PARALLEL_WORKERS=4`）；`_dn()` 用 `threading.local()`
  为每个 I/O 线程建立独立 `RPCClient`（统一登记、`close()` 时先 shutdown executor
  再关闭连接）；读通过 `_run_parallel(self._fetch_chunk, chunks)` 并行取块并按索引
  拼接（失败取消/等待后抛出）；写先生成全量 chunk 规格并登记清理集合，`upload_one`
  并行上传/降级重试/校验 ack，等待 future 期间按 `lease_ttl/2` 续约，结果按索引
  组装后 `commit_write`。
- **权限位（owner/group/other）**：`Inode` 新增 `owner/group`（默认 root，兼容
  旧快照/WAL），`mode` 9 位 POSIX 权限；`MetadataStore._normalize_identity/_allows/
  _require_ancestors_execute/_require_access/_require_dir_mutation` 统一判定，
  `user=="root"` 绕过；MDS `stat/list/mkdir/create/delete/open/commit_write/chmod`
  接收 `user/groups`，新增 `PermissionDeniedError` 与 `chmod`；`DFSClient` 构造参数
  `user/groups/group` 与 `chmod(path,mode)`；CLI `--user/--groups/--mode` 与
  `chmod` 子命令；`open(r/w)` 检查目标 read/write+祖先 execute，目录创建/删除检查
  父目录 write+execute，`list` 需 read+execute，`commit_write` 复核写权限。
- D20：`docs/ai_usage.md`、`docs/demo_rehearsal.md`、`scripts/package.ps1`（生成
  `学号_姓名.zip`，排除运行期目录与缓存），README 汇总端口/角色/启动/测试/打包；
  加分项专项测试位于 `tests/test_bonus_*.py`。

## 7. 故障注入与测试现状

`FaultConfig` 已就绪（D13 的 T1–T9 将复用）。当前 **116 项测试**全部通过：
RPC 17、元数据 23、MDS 端到端 5、chunk 存储 15、DN 端到端 3、客户端端到端 9、
复制管道与副本表 9、租约 6、客户端缓存 8、故障容错 T1–T5 5、D14 日志字段 1、
D15 恢复闭环 4、Web 控制台 4、D19 加分项 7（LRU 2、并行 2、权限 2、校验和修复 1）；
全量矩阵 T1–T9 可用 `scripts/run_matrix_t1_t9.ps1` 一键运行，详见 `docs/test_report.md`。

## 8. 权衡与局限性

- MDS 单点（题目允许，与 GFS 一致）；租约、客户端失效注册表与 DN 成员表均为
  MDS 内存态：MDS 重启后清空，DN 心跳会重新注册并触发 `needs_report` 上报，
  租约/注册端点由客户端下次操作恢复，副本表本身由 inode WAL/快照重建；
- 降级写只在次副本失败且主副本可达时触发；主副本不可达时写请求失败回滚；
  降级 chunk 处于 `degraded` 直到目标 DN 恢复并上报触发 reconcile；若 DN 永不
  恢复则长期处于降级状态（题目允许风险表已声明）；
- 坏副本修复由读路径坏副本上报、DN 重启 `report_chunks` 或手动
  `repair_now`/`scrub_chunks` 触发，尚无周期性后台全量巡检；若某 chunk 的全部
  副本同时丢失/损坏则无健康源可重建，保留 degraded/pending 等待人工恢复；修复
  复制使用幂等覆盖，不额外比较目标已有残留；
- 心跳检测以时间阈值（interval × miss_limit）判定连续丢失，网络抖动超过阈值
  会进入 dead（恢复心跳后立即转回 alive 并触发重新上报）；
- MDS 重启后租约由 `leases.json` 恢复（原子替换，不做多副本/校验和）；客户端
  失效注册表仍为内存态，需客户端重新注册，缓存一致性由版本校验与 TTL 兜底；
- 删除路径 `rm/delete` 暂不参与租约冲突（并发写+删除的竞争留待后续完善）；
- 转发失败时主副本回滚本地副本；若下游已写入但 ack 丢失，依赖客户端清理
  尽力删除，客户端也失败时可能残留未被元数据引用的孤儿 chunk；
- 缓存失效推送尽力而为，依赖打开时版本校验与 TTL 兜底；D19 已加容量受控 LRU
  （默认 8 条目，内存超限清磁盘，磁盘旧条按需清理），但未实现 LFU/字节上限，
  TTL 自写入起算不滑动续期；同一 client cache 目录跨集群复用前需清理；
- 整文件覆盖写，非追加写；不支持随机区间写；
- 元数据每次变更 fsync、快照全量写入，命名空间大时 checkpoint 开销线性增长；
- 读整块进内存，chunk 上限 8MB；并行 I/O 默认 4 线程、每线程独立 RPC 连接，
  chunk 少时自动顺序；
- D19 权限为课程级 POSIX 9 位模型（owner/group/other + root 绕过，组名为字符串，
  无真实鉴权/ACL/SUID/sticky，`update` 管理接口不受权限约束）；未实现 `rename`、
  递归删除；
- 单机多进程模拟，网络分区以进程级故障 + RPC 丢包模拟；
- Web 控制台为本地演示工具：默认只绑定 127.0.0.1，无鉴权/HTTPS，不应暴露公网；
  读接口按 UTF-8（errors=replace）展示内容，二进制文件仅提示 `is_binary`；kill/start DN
  依赖本机进程与 `run/pids.json`，跨机部署需改用远程进程管理。
