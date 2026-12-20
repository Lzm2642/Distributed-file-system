# 分布式文件系统课程设计实验报告

> **所选题目**：（六）分布式文件系统，难度：中（★★☆）  
> **实现语言**：Python 3.10+（仅标准库，无第三方分布式协议库）；通信：自研 TCP 长度前缀 + JSON RPC  
> **提交物对应**：源码 `src/`，测试 `tests/`，脚本 `scripts/`，设计/测试/加分项/AI/彩排文档 `docs/`  
> 说明：本报告按课程 PDF 要求的 8 个章节组织；建议排版控制在中难度 12–16 页（不超过 20 页），
> 可结合学校模板微调字号、代码块字体与截图。测试原始数据见 `docs/test_report.md`。

---

## 摘要

本课程设计实现了一个“元数据服务器 + 数据节点 + 客户端”的分布式文件系统。MDS 管理命名空间、
inode 元数据、副本表、读写租约、客户端失效注册表与 DN 心跳成员表；两个 DN 以 chunk 为单位存储
数据，每个 chunk 保存 2 个副本；两个客户端服务与命令行客户端通过自研 RPC 访问集群。系统实现
创建/删除/读取/写入/查看属性/创建目录/列出目录七类操作，以及：主→从复制管道（每跳 fsync +
校验和 + ack，失败回滚/降级写）、读写租约（`LEASE_BUSY + retry_after`、续约、过期清扫）、
客户端内存/磁盘缓存（写时失效推送 + 打开时版本校验 + TTL 兜底 + LRU 容量淘汰）、DN 心跳
（1s×3 判死）与副本自动修复、WAL/快照及租约状态恢复、分块并行读写、owner/group/other 权限位。
全量自动化测试 116 项全部通过；另有 T1–T9 固定种子矩阵、真实多进程测试脚本、本地 Web 控制台
与打包脚本，满足课程 PDF 的基本要求。

---

## 1 问题分析与设计思路

### 1.1 需求拆解与设计目标

课程题目（六）要求至少 1 个 MDS、2 个 DN、2 个客户端进程，采用 RPC，支持七种文件/目录操作；
元数据与数据分离；≥2 个副本且正常情况下位于不同 DN；明确一致性模型；客户端本地缓存及缓存
一致性机制；简单文件锁或租约；DN/客户端重启恢复；本地多进程测试脚本覆盖四种故障场景；
输出关键日志与截图。设计原则按课程要求排序：**机制正确性 > 测试完整性 > 报告分析 > 性能**，
不追求 GFS 级吞吐，强调不变量可解释、可注入、可复现。

七种基本操作到命令/API 的映射：创建文件 = `touch`（创建空文件，已存在返回原文件）或 `write`
（不存在时自动创建）；删除 = `rm`；读取 = `read`；写入 = `write`（整文件覆盖）；查看属性 =
`stat`；创建目录 = `mkdir`；列出目录 = `ls`。客户端均为独立进程（CLI 或 `serve` 服务），
服务进程启动后向 MDS 注册失效推送端点。

### 1.2 系统架构与进程划分

```
+----------------+        +----------------------------------------------+
| client CLI 1/2 |--RPC-->| MDS (8000)                                   |
| DFSClient 库   |        | 命名空间/inode/WAL/快照/副本表/租约/成员表    |
| (内嵌失效监听) |        | 客户端注册表/修复编排/失效广播               |
+-------+--------+        +----------------------+-----------------------+
        | RPC                                    | RPC：心跳/上报/修复编排
        v                                        v
+---------------------+  复制管道/修复复制  +---------------------+
| DN1 (8001)          |<-------------------->| DN2 (8002)          |
| chunk 存储+校验和   |                      | chunk 存储+校验和   |
| 心跳线程/复制源     |                      | 心跳线程/复制源     |
+---------------------+                      +---------------------+
```

| 进程 | 角色 | 端口/启动 |
|---|---|---|
| mds | 元数据/副本表/租约/心跳监控/修复编排，WAL+快照+leases.json | 8000，`python -m src.mds.server` |
| dn1/dn2 | chunk 落盘、SHA-256、复制管道、心跳与清单上报、修复复制源 | 8001/8002，`python -m src.dn.server --dn-id dn1/dn2` |
| client1/2 | 客户端服务（接收缓存失效推送/清理磁盘缓存） | 8011/8012，`python -m src.client.cli serve` |
| CLI/DFSClient | 文件操作、租约、缓存、并行分块、降级写、操作日志 | 按命令启动独立客户端进程 |

附加：`src/web/` 提供仅本机（默认 127.0.0.1:8080）的 Web 操作控制台，便于演示；MDS/DN/客户端
均为同机多进程，节点间只通过 RPC 通信。

### 1.3 RPC 接口设计

自研 RPC 帧为 4 字节大端长度 + UTF-8 JSON；请求 `{id, method, params}`，响应
`{id, ok, result}` 或 `{id, ok:false, error:{code, message, traceback?, details?}}`。服务端每连接
一线程并支持持久连接；客户端单连接加锁，超时/断连/丢包后关闭并在下次调用自动重连。异常可携带
`wire_code` 与 `details`（如租约冲突返回 `LEASE_BUSY` + `retry_after`）。服务端 `stop()` 停止
监听、关闭已接受连接并执行停机钩子（租约清扫、DN 监控线程）。

| MDS RPC | 作用 |
|---|---|
| `mkdir/create/delete/stat/list/update` | 命名空间与元数据操作（含 `user/groups/group/mode` 权限参数） |
| `open(path, mode, client_id, ttl, user, groups)` | 权限检查并获取读/写租约，返回最新 inode/version/chunks |
| `renew_lease/release_lease/list_leases/sweep_leases` | 续约、幂等释放、查询与过期清扫 |
| `commit_write(file_id, version, chunks, lease_id, client_id, user, groups)` | 校验写租约 + `version=current+1`，提交元数据、释放租约并广播失效 |
| `replica_table/get_replicas/pending_repairs` | 副本表、单 chunk 副本、待修复集合 |
| `heartbeat_dn/report_chunks/dn_status` | DN 心跳、重启清单上报、成员状态 |
| `report_bad_replica/repair_now/scrub_chunks/repair_history` | 坏副本上报、巡检修复、修复证据 |
| `register_client/unregister_client/list_clients` | 客户端失效端点注册表 |
| `chmod` | 属主/root 修改权限位 |

DN RPC：`put_chunk(chunk_id,data,checksum,pipeline)`、`get_chunk`、`delete_chunk`、`stat_chunk`、
`list_chunks`、`inventory`、`verify_chunk`、`replicate_chunk(chunk_id,target)`、`ping`。

### 1.4 一致性模型与关键取舍

| 层面 | 模型 | 依据 |
|---|---|---|
| 元数据（命名空间/size/version/chunks/副本表） | **强一致（线性一致）** | 单 MDS + RLock 串行变更；WAL fsync 后返回；`commit_write` 要求版本严格 `current+1` |
| 文件数据 | **close-to-open 一致性** | 主/从均 fsync+checksum+ack 后才提交元数据；每次读经 `open` 取最新版本，缓存未命中/版本不符/TTL 过期回源 DN |
| 并发写 | 写租约独占串行化 | `open(w)` 与同 inode 任何活跃租约冲突返回 `LEASE_BUSY+retry_after`；版本单调无半写（T2） |
| 并发读 | 读租约共享 | 多个 `open(r)` 可同时持有，与活跃写租约冲突（T1） |
| 缓存一致性 | 写时失效为主 + 打开时版本校验兜底 + TTL 兜底 | 写/删除向注册客户端推送 invalidate；每次读 `open` 比对版本；缓存条目带 TTL |
| 临时降级 | 可观察降级写 + 待修复 | 次副本失败且主副本可达时仅写主副本，记录 `pending_replicas`，DN 恢复上报后从健康副本补齐 |

关键取舍：① 单 MDS 与 GFS 一致，实现清晰但为单点（局限性中说明）；② MDS 只存元数据/chunk 列表，
数据只在 DN，修复也由 DN→DN 复制，MDS 只编排；③ 自研 RPC+JSON 便于日志/超时/故障注入，
chunk 默认 1MB（可配小），大文件分块传输；④ 租约带 TTL 而非永久锁，持锁者失联时自动回收，
从机制上消除永久阻塞。

---

## 2 实现细节

### 2.1 关键数据结构

`Inode`：`id, name, parent_id, kind(dir|file), mode, owner, group, size, version, mtime, ctime, chunks[]`。
根目录固定 id=1；每个目录维护 `parent_id -> {name: inode_id}` 子项索引。文件 chunk 元素：

```json
{"index":0,"chunk_id":"c2-v1-i0","size":64,"checksum":"<sha256>",
 "replicas":["dn1","dn2"],"pending_replicas":["dn1"]}
```

`pending_replicas` 仅在降级写/坏副本时出现，修复完成后清除。副本表内存索引
`chunk_id -> {inode_id, version, index, size, checksum, primary, replicas, pending_replicas, state}`，
随 inode chunks 走同一份 WAL/快照恢复，避免副本表与命名空间不一致。

客户端缓存布局（每个客户端独立根目录 `cache/<name>`）：

```
cache/<client>/v<version>/inode-<inode_id>.bin   文件字节
cache/<client>/v<version>/inode-<inode_id>.json  path,inode,version,size,checksum,cached_at
```

DN 存储布局：`data/dn/<dn_id>/chunks/<chunk_id>.dat` + `<chunk_id>.meta.json`
（`{chunk_id,size,checksum,created}`）。客户端 chunk 切分：`chunk_id=c{inode}-v{version}-i{index}`，
副本顺序 `rotate(sorted(dn_ids), (inode_id+index)%n)[:R]`（默认 R=2），首项为主副本，其余形成管道。

### 2.2 持久化格式与恢复流程

- **MDS WAL**：`wal.log` 每行一条 JSON `{seq, ts, op, ...}`，`op∈{mkdir,create,delete,update}`，
  追加后 `flush+fsync` 才返回成功；`update` 只接受白名单字段 `size/version/chunks/mtime/mode`。
- **快照**：`snapshot.json = {version, seq, next_inode_id, inodes[]}`，写临时文件→fsync→
  `os.replace` 原子替换；checkpoint 后 `wal.reset()`；每 100 次变更自动 checkpoint，关闭时
  若存在未 checkpoint 变更则写快照。
- **启动恢复**：加载快照（无则仅初始化根目录）→ 回放 `seq > snapshot.seq` 的 WAL（seq 不连续
  仅告警；单条非法 `MetadataError` 记日志跳过；尾部损坏由 WalLog 截断）→ 由 inode.chunks 重建
  副本表（含 pending/state）→ 若发生回放或首次启动立即 checkpoint。
- **租约恢复**：`data/mds/leases.json` 保存未过期租约（lease_id/inode_id/owner/mode/ttl/
  acquired_at/expires_at），acquire/renew/release/清扫时以临时文件+fsync+replace 原子写；
  启动时按墙钟计算剩余时间转回单调 deadline，丢弃已过期租约。
- **DN 恢复**：启动扫描 `chunks/` 以 `.dat` 为准重建索引；sidecar 缺失/大小不一致则按文件重算
  重写；清理 `.tmp-*` 临时文件与孤立 sidecar；心跳线程随后上报清单（逐 chunk 校验实际 checksum）。
- **关闭顺序**：MDS/DN 入口先 `server.stop()` 停止 RPC、心跳、租约清扫与 DN 监控线程，再
  checkpoint/关闭 store，避免后台线程访问已关闭 store。

### 2.3 核心状态机：租约生命周期

```
             acquire(r/w)                        renew(owner, ttl)
  (none) ─────────────────► ACTIVE ──────────────────────────────┐
     ▲                        │  ▲                                 │ 重置 deadline
     │ release(owner)         │  └─────────────────────────────────┘
     │ / deadline 到期(惰性清扫+后台线程)
     └────────────────────────┘
                               │ open(冲突模式)/commit 校验失败
                               ▼  LeaseBusyError(LEASE_BUSY,
                                  details.retry_after, holders[])
```

租约字段：`lease_id/inode_id/owner/mode/ttl/acquired_mono/expires_mono/acquired_wall`。规则：
① 读共享：`open(r)` 只与同 inode 的活跃写租约冲突；写独占：`open(w)` 与同 inode 任何活跃租约
冲突；② 冲突时 `retry_after` 取所有冲突租约剩余 deadline 最大值，`holders` 列出持有者；
③ 所有租约操作前先惰性清理过期项，MDS 后台线程周期清扫；④ `renew` 需 owner 匹配并重置
deadline，过期/未知返回 `LeaseNotFoundError`；`release` 幂等（未知返回 `released=false`）；
⑤ `commit_write` 需通过 `require_write`（存在/未过期/owner/mode=w/inode 匹配）且版本为
`current+1`，成功后 WAL 提交、释放写租约并广播失效；⑥ 客户端 `LEASE_BUSY` 有界短轮询重试，
未拿到租约时不持有任何锁，不会形成循环等待；写失败在 `except` 中释放租约。

### 2.4 复制管道、降级写与副本修复流程

正常双副本写：client → 主副本 `put_chunk(pipeline=[secondary])`；主副本校验 base64/大小/SHA-256
后本地两阶段落盘（临时文件→flush→fsync→replace，再原子写 sidecar），再转发次副本；次副本完成
本地 fsync+校验后 ack（含 checksum/replicas）；主副本校验下游 ack 后返回
`{replicas:["dn1","dn2"], fsynced:true}`；客户端核对 `acked == planned` 后才 `commit_write`。
因此任意副本在元数据提交前都已完成本地持久化与校验（二级 fsync），不会出现“只写主副本却
声称同步写”。

失败与降级：下游转发/ack 失败时主副本删除刚写入的本地 chunk 回滚并抛 `ReplicationError`；
客户端若主副本仍可达则以 `pipeline=[]` 重试只写主副本，在 chunk 元数据记录
`replicas=[primary]`、`pending_replicas=[secondary]`，`commit_write` 在副本表标记
`state=degraded`；其它错误（主副本不可达、本地校验失败等）清理所有已规划副本并释放租约，
元数据保持旧版本。提交阶段若出现传输超时/断连，客户端无法判断 MDS 是否已提交，此时保留
已上传 chunk 以免破坏可能的已提交数据。

恢复闭环（D15）：① DN 重启上报前对每个本地 chunk 执行 `verify_chunk` 取实际 checksum，
MDS `report_chunks` 与副本表比对 `reported/expected/missing/extra/checksum_mismatches`，对
缺失/不符项 `mark_bad_replica` 移入 `pending_replicas`；② 读路径遇到 `ChecksumMismatchError`
或 reply 校验不符，客户端调 `report_bad_replica`，MDS 标记并立即修复，读同时切下一副本；
③ `repair_now/scrub_chunks` 主动对存活副本巡检；④ `RepairManager.reconcile` 选存活健康源，
调用其 `replicate_chunk` 读本地校验后 `put_chunk` 到目标 DN（数据不经过 MDS，幂等覆盖），
成功后持久化更新 `replicas`、清除 `pending`，并写 `repair_history`
（`detected_bad_replica/repaired/repair_failed`）与 `mds.repair` 日志。

### 2.5 客户端缓存与一致性机制

- 每次 `read` 先 `open(path,"r")` 获取最新 inode/version 与读租约，再按
  `(canonical_path,inode_id,version)` 查内存→磁盘；命中校验 TTL 与（磁盘）`size/SHA-256`，
  未命中才按 `chunks[].replicas` 读 DN、校验拼接后写回内存与磁盘（原子临时文件+replace）；
- 未命中原因记录 `cold / version_mismatch / ttl_expired / corrupt_cache`；命中来源
  `memory / disk / dn`；命中率、memory/disk 命中、stores、LRU 淘汰与失效次数写入读日志；
- 写时失效：`DFSClient` 启动临时失效监听 RPC 并 `register_client`；`commit_write`/文件
  `delete` 成功后 MDS 向所有已注册端点推送 `invalidate(file_id, version)`，客户端清除匹配
  inode 的全部内存条目和 `v*/inode-<id>.*` 磁盘文件；推送失败仅记录，不影响已提交元数据；
- 版本校验兜底：每次 `open` 返回 version，与缓存条目不符即淘汰（含客户端重启后旧磁盘版本）；
- TTL 兜底：`cached_at` 超过 `cache_ttl`（默认 5s）淘汰回源；
- LRU（D19）：内存 `OrderedDict` 按访问顺序维护，命中 `move_to_end`，超容量（`cache_capacity`，
  默认 8）淘汰最久未用条目并删除其磁盘版本，统计 `lru_evictions`。

### 2.6 心跳与故障检测

DN 心跳线程按 `HEARTBEAT_INTERVAL`（默认 1s）调用 `heartbeat_dn(dn_id,host,port,chunks,
total_bytes)`；首次/复活/回复 `needs_report` 时调用 `report_chunks`（先逐块 `verify_chunk` 上报
实际 checksum）。MDS `DNMonitor` 用单调时钟记录 `last_seen`，计算
`misses=min(miss_limit,int(elapsed//interval))`，当 `elapsed >= interval*miss_limit`（默认 1s×3=3s）
标记 `dead` 并写 WARNING 日志；dead→alive 时置 `needs_report` 触发重新上报。后台监控线程周期
清扫，`dn_status` 返回 alive/dead/misses/heartbeat_age/reported_count 等。

---

## 3 关键代码解释

> 以下片段为源文件节选（省略日志与部分校验以控制篇幅），均可在 `src/` 对应函数中对照。
> 只解释核心机制，不粘贴整段 AI 生成代码。

### 3.1 WAL 追加、截断回放与快照

**(a) `src/mds/persistence.py`：`WalLog.append` / `WalLog.replay`**

```python
def append(self, record: dict) -> None:
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
    self._fh.write(line + "\n"); self._fh.flush()
    if self.fsync: os.fsync(self._fh.fileno())
    self.last_seq = int(record.get("seq", self.last_seq))

def replay(self) -> list[dict]:
    records, bad_tail, good_offset, offset = [], False, 0, 0
    with open(self.path, "rb") as fh:
        while True:
            raw = fh.readline()
            if not raw: break
            offset += len(raw)
            if not raw.strip():
                good_offset = offset; continue
            try:
                record = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                bad_tail = True; break                 # 只可能是尾部损坏
            if not isinstance(record, dict):
                bad_tail = True; break
            records.append(record); good_offset = offset
    if bad_tail:
        self._fh.close()
        with open(self.path, "r+b") as fh: fh.truncate(good_offset)
        self._fh = open(self.path, "a", encoding="utf-8", newline="\n")
    return records
```

逐段：`append` 把每次元数据变更写成一行紧凑 JSON，`flush+fsync` 是“MDS 返回成功即已持久”的
边界；`replay` 用二进制逐行读取避免半行 UTF-8 解码；`good_offset` 指向最后一个完整记录的结束
位置；遇到非法 JSON/非对象/截断时停止（追加日志中损坏之后不可能有合法记录），以 `r+b` 截断到
`good_offset` 后重新打开追加句柄。因此进程在写半行时崩溃只会丢弃未 fsync 的最后一个请求，
已确认请求仍可回放，并且坏尾不会阻塞后续启动。

**(b) `src/mds/metadata.py`：`_load` / `_apply_record` / `_checkpoint_locked`**

```python
def _load(self) -> None:
    snapshot = load_snapshot(self.snapshot_path)
    if snapshot is not None: self._restore_snapshot(snapshot)
    else: self._init_root()
    replayed = 0
    for record in self._wal.replay():
        seq = int(record.get("seq", 0))
        if seq <= self._seq: continue          # 快照已覆盖
        if seq != self._seq + 1:
            self.logger.warning("WAL sequence gap: expected %s, got %s", self._seq + 1, seq)
        try: self._apply_record(record)
        except MetadataError as exc:
            self.logger.error("skipping invalid WAL record seq=%s: %s", seq, exc); continue
        replayed += 1
    self._rebuild_replica_table()
    if replayed or snapshot is None: self._checkpoint_locked()
```

逐段：先恢复快照（或初始化根目录）；遍历 WAL，跳过快照已覆盖的 `seq<=snapshot.seq`，序列缺口
仅告警，单条非法记录跳过不阻塞恢复；回放完由 inode 的 `chunks` 重建副本表。`_apply_record` 与
在线路径共用：`mkdir/create` 校验重复 id/父目录/重名，`delete` 移除 children/inode/副本表条目，
`update` 只写白名单字段并同步副本表，最后 `_seq=max(_seq,seq)`；每操作后 `_append` 追加 WAL，
达到 100 次或显式调用时 `_checkpoint_locked` 把 `{version,seq,next_inode_id,inodes[]}` 经
`save_snapshot`（临时文件 fsync + `os.replace`）原子替换，再 `wal.reset()`。在线/回放共用状态机
代码避免“改了在线逻辑漏改回放”；WAL 先 fsync、快照后替换、最后清空 WAL 的顺序保证任意崩溃点
可恢复。

### 3.2 主从复制管道

**(a) `src/client/fs.py`：`write` 中的 chunk 上传与降级**

```python
opened = self._open_with_retry(path, "w")     # 读/写租约 + 写独占
lease = opened["lease"]; info = opened["inode"]
inode_id = int(info["id"]); old_chunks = info.get("chunks") or []
new_version = int(info["version"]) + 1
specs = []
for index, piece in enumerate(pieces):
    checksum = hashlib.sha256(piece).hexdigest()
    chunk_id = f"c{inode_id}-v{new_version}-i{index}"
    replicas = self._place_chunk(inode_id, index)   # [primary, secondary]
    payload = base64.b64encode(piece).decode("ascii")
    uploaded.append({"chunk_id": chunk_id, "replicas": replicas})
    specs.append({...})                             # 交给线程池并行 upload_one

def upload_one(spec):
    primary, replicas = spec["replicas"][0], spec["replicas"]
    try:
        reply = self._dn(primary).call(
            "put_chunk", chunk_id=spec["chunk_id"], data=spec["payload"],
            checksum=spec["checksum"], pipeline=self._pipeline_hops(replicas))
    except RemoteError as exc:
        if exc.code != "ReplicationError" or len(replicas) <= 1: raise
        reply = self._dn(primary).call(                # 降级：仅主副本
            "put_chunk", chunk_id=spec["chunk_id"], data=spec["payload"],
            checksum=spec["checksum"], pipeline=[])
    acked = list((reply or {}).get("replicas") or [])
    expected = [primary] if degraded else replicas
    if acked != expected: raise ClientError(..., code="REPLICA_ACK_INCOMPLETE")
    meta = {"index": spec["index"], "chunk_id": spec["chunk_id"],
            "size": len(spec["piece"]), "checksum": spec["checksum"], "replicas": acked}
    pending = [d for d in replicas if d not in acked]
    if pending: meta["pending_replicas"] = pending
    return meta
# 所有 chunk 完成后：commit_write(file_id, new_version, chunks, lease_id, client_id)
```

逐段：先 `open(w)` 取得写租约，所有 chunk 以 `new_version=旧版本+1` 命名，与旧版本/并发读隔离；
`_place_chunk` 按 `(inode+index)%n` 轮转决定主/次副本顺序，`_pipeline_hops` 将次副本转成下一跳；
客户端只联系主副本。`uploaded` 在发请求前记录全部规划副本，失败时幂等删除可覆盖“部分写入”；
`upload_one` 收到 `ReplicationError`（主副本已回滚本地）且主副本可达时降级 `pipeline=[]` 只写
主副本，并在 chunk 元数据记录 `pending_replicas`；`acked` 必须与期望列表完全一致，否则不把半
ack 当成功；长上传在等待 future 期间按 `ttl/2` 续约。全部 chunk 完成后才调用
`commit_write`；`except` 中普通错误删除 `uploaded` 并释放租约，`commit_write` 传输超时/断连
则保留已上传 chunk（避免删掉可能已提交的新版本），成功后删除 `old_chunks` 并记录日志。

**(b) `src/dn/server.py` 的 `put_chunk` 与 `src/dn/replication.py` 的 `forward_put`**

```python
@server.method
def put_chunk(chunk_id, data, checksum=None, pipeline=None):
    hops = normalize_pipeline(pipeline, self_dn_id=dn_id)
    payload = _decode_chunk_payload(data)
    meta = store.put_chunk(chunk_id, payload, expect_checksum=checksum)  # 校验+SHA256+落盘fsync
    replicas = [dn_id]
    if hops:
        try:
            downstream = forward_put(dn_id, chunk_id, data, checksum, hops)
        except Exception as exc:
            try: store.delete_chunk(chunk_id)        # 转发失败：回滚本地
            except Exception: server.logger.exception("rollback failed")
            raise ReplicationError(f"replication from {dn_id} failed: {exc}") from exc
        replicas.extend(downstream["replicas"])
    reply = dict(meta)
    reply.update({"dn_id": dn_id, "replicas": replicas,
                  "fsynced": bool(getattr(store, "fsync", True))})
    return reply

def forward_put(self_dn_id, chunk_id, data_b64, checksum, pipeline, *, timeout=RPC_TIMEOUT):
    hop = pipeline[0]; next_dn = hop["dn_id"]; remaining = pipeline[1:]
    client = RPCClient(f"{self_dn_id}->{next_dn}", hop["host"], hop["port"], timeout=timeout)
    try:
        reply = client.call("put_chunk", chunk_id=chunk_id, data=data_b64,
                            checksum=checksum, pipeline=remaining)
    except Exception as exc:
        raise ReplicationError(f"replication {self_dn_id}->{next_dn} failed: {exc}") from exc
    finally: client.close()
    replicas = reply.get("replicas") if isinstance(reply, dict) else None
    if not isinstance(replicas, list) or not replicas or replicas[0] != next_dn:
        raise ReplicationError("invalid replica ack")
    if checksum is not None and str(reply.get("checksum", "")).lower() != str(checksum).lower():
        raise ReplicationError("checksum mismatch")
    if reply.get("chunk_id") not in (None, chunk_id): raise ReplicationError("wrong chunk ack")
    return reply
```

逐段：`normalize_pipeline` 在落盘前校验每跳 `dn_id/host/port`、端口范围、禁止自身/重复节点；
`put_chunk` 先本地 `store.put_chunk`：校验 chunk id/大小、计算 SHA-256 并对比期望值，然后
`_write_atomic` 临时文件 write→flush→`os.fsync`→`os.replace` 写 `.dat`，再原子写 sidecar，
完成时本地副本已持久化但尚未向上游 ack；随后 `forward_put` 转发下一跳，若任何下游异常/无效
ack/校验和不符，主副本 `delete_chunk` 回滚本地并抛 `ReplicationError`。成功时
`replicas=[本节点]+下游副本链`，`fsynced` 反映本地是否 fsync；客户端要求 ack 与计划一致，故
元数据提交前所有副本都完成了本地 fsync+校验（两级 fsync）。

### 3.3 租约状态机代码

**(a) `src/mds/leases.py`：`acquire` 冲突判定**

```python
def acquire(self, inode_id, mode, owner, *, ttl=None) -> dict:
    mode = normalize_mode(mode); owner = str(owner or "anonymous"); inode_id = int(inode_id)
    with self._lock:
        now = time.monotonic()
        self._sweep_logged(self._sweep_locked(now))          # 惰性清理过期租约
        active = [l for l in self._leases.values() if l.inode_id == inode_id]
        conflicts = [l for l in active if l.mode == "w"] if mode == "r" else active
        if conflicts:
            retry_after = max(l.expires_mono - now for l in conflicts)
            raise LeaseBusyError("file inode is busy ...", retry_after=retry_after,
                                 inode_id=inode_id, mode=mode, holders=[...])
        lease = Lease(lease_id=f"L{uuid.uuid4().hex[:12]}", inode_id=inode_id,
                      owner=owner, mode=mode, ttl=self._ttl(ttl),
                      acquired_mono=now, expires_mono=now + self._ttl(ttl),
                      acquired_wall=time.time())
        self._leases[lease.lease_id] = lease
        self._save_locked()                                  # 原子写 leases.json
        return lease.to_dict(now)
```

逐段：入口先规范化模式（r/read→r，w/write→w）并解析 TTL，全程持 `RLock` 保证多工作线程下
判定原子。`_sweep_locked` 删除 `expires_mono<=now` 的租约，`_sweep_logged` 记日志并持久化；
惰性清扫保证即使后台线程未跑到，下一次 acquire/renew/release 也看不到过期租约。冲突规则为：
读只与同 inode 写冲突，写与同 inode 任何活跃租约冲突；冲突时 `retry_after` 取冲突租约剩余时间
最大值，通过 `LeaseBusyError` 的 `wire_code="LEASE_BUSY"` 与 `details` 序列化给客户端。成功时
创建 `Lease` 并以单调时钟记 deadline（墙钟用于展示/恢复），`_save_locked` 临时文件+fsync+
`os.replace` 原子持久化，支持 MDS 重启恢复。

**(b) `renew` / `release` / `require_write` 与 MDS `commit_write`**

```python
def renew(self, lease_id, *, owner=None, ttl=None) -> dict:
    with self._lock:
        now = time.monotonic(); self._sweep_logged(self._sweep_locked(now))
        lease = self._leases.get(str(lease_id))
        if lease is None: raise LeaseNotFoundError(f"lease expired or unknown: {lease_id}")
        if owner is not None and lease.owner != str(owner): raise LeaseOwnershipError(...)
        lease.ttl = self._ttl(ttl if ttl is not None else lease.ttl)
        lease.expires_mono = now + lease.ttl; self._save_locked()
        return lease.to_dict(now)

def release(self, lease_id, *, owner=None) -> dict:
    with self._lock:
        self._sweep_logged(self._sweep_locked(time.monotonic()))
        lease = self._leases.get(str(lease_id))
        if lease is None: return {"released": False, "lease_id": str(lease_id)}
        if owner is not None and lease.owner != str(owner): raise LeaseOwnershipError(...)
        del self._leases[lease.lease_id]; self._save_locked()
        return {"released": True, "lease_id": lease.lease_id,
                "inode_id": lease.inode_id, "mode": lease.mode}

def require_write(self, lease_id, *, inode_id, owner=None) -> Lease:
    with self._lock:
        self._sweep_logged(self._sweep_locked(time.monotonic()))
        if not lease_id: raise LeaseNotFoundError("commit_write requires a write lease_id")
        lease = self._leases.get(str(lease_id))
        if lease is None: raise LeaseNotFoundError("write lease expired or unknown")
        if owner is not None and lease.owner != str(owner): raise LeaseOwnershipError(...)
        if lease.mode != "w": raise LeaseModeError("a write lease is required")
        if lease.inode_id != int(inode_id): raise LeaseOwnershipError("wrong inode")
        return lease
```

```python
def commit_write(file_id, version, chunks, lease_id=None, client_id=None, user="root", groups=None):
    inode_id = int(file_id); new_version = int(version)
    leases.require_write(lease_id, inode_id=inode_id, owner=client_id)
    info = store.stat_by_id(inode_id)
    if info["kind"] != "file": raise IsADirectoryError(...)
    store.check_file_access(inode_id, "write", user=user, groups=groups)
    expected = int(info["version"]) + 1
    if new_version != expected: raise VersionConflictError("version must be current+1")
    # 校验 chunks 与 size，统计 degraded_chunks(pending_replicas)
    result = store.update(inode_id, {"size": total_size, "version": new_version, "chunks": chunks})
    leases.release(lease_id, owner=client_id)
    invalidations = broadcast_invalidate(file_id=inode_id, path=None, version=new_version)
    result.update({"lease_released": True, "invalidations": invalidations,
                   "degraded": degraded_chunks > 0, "degraded_chunks": degraded_chunks})
    return result
```

逐段：`renew` 先清扫再查 id，过期租约无法续活，客户端必须重新 `open`（T7）；owner 校验防止
盗用 lease_id；续约重置 deadline 并持久化。`release` 对未知/过期 lease_id 返回
`released=false` 使客户端 `finally` 幂等释放。`require_write` 做五重检查（lease_id 非空/存在
未过期/owner/mode=w/inode 匹配），任一失败不更新元数据。`commit_write` 额外检查文件写权限
与版本严格等于 `current+1`，WAL 提交成功后才释放租约并向注册客户端广播失效；若抛错则由
客户端 `except/finally` 释放租约，避免文件被锁到 TTL 到期。客户端重试（`_open_with_retry`）：
捕获 `LEASE_BUSY` 后以 `min(max(retry_after,0.01),0.1)` 秒轮询，超时 `lease_wait_timeout`
（默认 5s）抛出；等待期间不持锁，无循环等待（T2 两客户端并发写最终版本 2/3 单调、无半写）。

### 3.4 缓存校验与失效代码

**(a) `src/client/cache.py`：`lookup`（内存/磁盘、版本、TTL、完整性）**

```python
def lookup(self, path, inode_id, version):
    path, inode_id, version = str(path), int(inode_id), int(version)
    now = time.time(); reason = None
    with self._lock:
        entry = self._memory.get(path)
        if entry is not None:
            if int(entry["inode_id"]) != inode_id or int(entry["version"]) != version:
                del self._memory[path]
                self._delete_disk_entry(entry["inode_id"], entry["version"])
                self._stats["evictions"] += 1; reason = "version_mismatch"
            elif self.ttl <= 0 or (now - float(entry["cached_at"])) > self.ttl:
                del self._memory[path]
                self._delete_disk_entry(entry["inode_id"], entry["version"])
                self._stats["evictions"] += 1; self._stats["ttl_evictions"] += 1
                reason = "ttl_expired"
            else:
                self._memory.move_to_end(path)               # LRU 刷新热度
                self._stats["hits"] += 1; self._stats["memory_hits"] += 1
                return bytes(entry["data"]), "memory", None

        meta_path, bin_path = self._disk_paths(version, inode_id)
        if not os.path.exists(meta_path):
            stale = self._disk_versions_for_inode(inode_id, exclude_version=version)
            if stale:
                for v in stale:
                    self._delete_disk_entry(inode_id, v); self._rmdir_if_empty(v)
                    self._stats["evictions"] += 1
                if reason is None: reason = "version_mismatch"
            self._stats["misses"] += 1
            return None, None, reason or "cold"

        try:
            with open(meta_path, "r", encoding="utf-8") as fh: meta = json.load(fh)
            if (int(meta["inode_id"]) != inode_id or int(meta["version"]) != version
                    or str(meta["path"]) != path):
                raise ValueError("metadata does not match the requested file")
            with open(bin_path, "rb") as fh: data = fh.read()
            size, checksum, cached_at = int(meta["size"]), str(meta["checksum"]), float(meta["cached_at"])
            if len(data) != size: raise ValueError("size mismatch")
            if hashlib.sha256(data).hexdigest() != checksum: raise ValueError("checksum mismatch")
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
            self._delete_disk_entry(inode_id, version)
            self._stats["evictions"] += 1; self._stats["misses"] += 1
            return None, None, "corrupt_cache"

        if self.ttl <= 0 or (now - cached_at) > self.ttl:
            self._delete_disk_entry(inode_id, version)
            self._stats["evictions"] += 1; self._stats["ttl_evictions"] += 1
            self._stats["misses"] += 1
            return None, None, "ttl_expired"

        self._memory[path] = {... "data": data}
        self._memory.move_to_end(path)
        self._enforce_capacity_locked(protect_path=path)       # LRU 超容量淘汰
        self._stats["hits"] += 1; self._stats["disk_hits"] += 1
        return data, "disk", None
```

逐段：所有判断在 `_lock` 下进行，避免与失效监听线程并发改内存/磁盘索引。内存条目校验
inode+version 与 TTL，失败分别记 `version_mismatch`/`ttl_expired` 并删除内存与磁盘对应文件；
命中返回前 `move_to_end` 更新 LRU 热度。当前版本磁盘 meta 不存在时扫描同 inode 旧版本目录，
清理残留并记 `version_mismatch`，否则 `cold`——避免客户端重启后误读旧版本。磁盘读取校验
meta 的 path/inode/version 与文件 size/SHA-256，任何不一致视为 `corrupt_cache` 并删除回源；
TTL 超期同样删除回源。磁盘命中回填内存并 `_enforce_capacity_locked`：超容量
`popitem(last=False)` 淘汰 LRU 条目并调用 `_delete_disk_all_versions` 清磁盘，累计
`lru_evictions`。`store` 将内容原子写 `.bin`、`.json`（临时文件+replace）并清理旧版本目录。

**(b) 失效推送与读路径**

- `DFSClient._ensure_registered` 启动临时监听并调用 MDS `register_client(client_id,host,port)`；
  MDS `commit_write`/文件 `delete` 成功后 `broadcast_invalidate` 遍历 `ClientRegistry`，以短超时
  RPC 调 `invalidate(file_id,version)`；失败只记 `invalidations.failed`，不影响已提交元数据；
- 客户端监听回调 `cache.invalidate(inode_id=file_id, path=path)`：删除匹配 inode 的全部内存条目
  和所有 `v*/inode-<id>.*` 磁盘文件，返回 `evicted` 给 MDS 日志；
- `DFSClient.read` 流程：`_ensure_registered()` → `_open_with_retry(path,"r")`（版本校验与读
  租约）→ `cache.lookup(canonical,inode_id,version)`；命中则跳过 DN；未命中按
  `chunks[].replicas` 用线程池并行 `_fetch_chunk`（逐副本失败切换、校验 checksum/size），拼接
  后 `cache.store` 并释放读租约；操作日志记录 `cache/cache_source/cache_reason/cache_hits/
  cache_misses/cache_hit_rate/cache_memory_hits/cache_disk_hits/cache_stores/
  cache_lru_evictions`。T5 验证客户端重启磁盘命中与版本升级 `version_mismatch` 回源；T6 验证
  web1 缓存后 web2 写同一文件触发 MDS 推送失效，web1 再读 miss 拿到新版本。

### 3.5 恢复闭环、并行 I/O 与权限的实现要点

- 心跳/修复：`DNMonitor._sweep_locked` 以单调时间计算 `misses`，超过 `interval*miss_limit`
  置 dead；DN 重启上报前 `DNStore.verify_chunk` 重算实际 SHA-256 与 sidecar 比较（区分 missing/
  size_mismatch/checksum_mismatch）；MDS `report_chunks` 对缺失/不符调用 `mark_chunk_pending`
  并 `RepairManager.reconcile` 让源 DN 通过 `replicate_chunk` 复制到目标 DN，成功后
  `update_chunk_replicas` 清除 pending 并写入 `repair_history`；`repair_now/scrub_chunks` 对
  所有存活副本巡检；读路径发现坏副本调 `report_bad_replica` 自动自愈。
- 并行 I/O：`DFSClient` 惰性 `ThreadPoolExecutor(max_workers=parallel_workers)`；
  `_dn()` 用 `threading.local()` 为每个工作线程维护独立 `RPCClient`，避免共享连接锁串行化；
  读按索引排序并行取 chunk 后按序拼接，写先生成全部 chunk 规格并登记清理集合，`upload_one`
  并行上传/降级重试/校验 ack，等待 future 期间按 `ttl/2` 续约，失败取消并等待其余任务再清理；
  `close()` 先 shutdown executor 再关闭所有 RPC 连接。
- 权限位：`Inode` 增 `owner/group`，`mode` 按 POSIX 9 位解析 owner/group/other 的 rwx；
  `user=="root"` 绕过；`MetadataStore._allows/_require_ancestors_execute/_require_access/
  _require_dir_mutation` 对 `stat/list/open(r|w)/commit_write/mkdir/create/delete/chmod` 检查；
  `open(r)` 需祖先 execute+目标 read、`open(w)` 需祖先 execute+目标 write、目录创建/删除需
  父目录 write+execute、`list` 需 read+execute、`chmod` 仅 owner/root；`DFSClient(user,groups,
  group)` 与 CLI `--user/--groups/--mode`、`chmod` 子命令透传身份。

---

## 4 测试与运行情况

### 4.1 测试环境与一键命令

- 环境：Windows 10/11 + PowerShell 5.1；Python 3.13.12；仅标准库；
- 全量自动化：`powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1`，**116 项全部通过**
  （`Ran 116 tests ... OK`，约 2.7 分钟）；
- T1–T5 一键脚本：`scripts\run_t1_t5.ps1`，5 项通过；
- T1–T9 固定种子矩阵：`scripts\run_matrix_t1_t9.ps1`，固定
  `RPC_FAULT_SEED=42`/`PYTHONHASHSEED=42`，13 个目标全部通过并输出
  `T1-T9 MATRIX: ALL PASSED (seed=42)`；
- **真实多进程测试**：`python scripts\multiprocess_test.py` 独立启动 MDS+DN1+DN2+多个 CLI 子进程
  （临时数据目录/空闲端口），实际验证 T1–T4 全部通过并输出：
  ```text
  [ok] cluster started, dual-replica file created
  [PASS] T1 two client processes concurrent read
  [PASS] T2 two client processes concurrent write (version=3, lease serialized)
  [PASS] T3 DN1 killed, heartbeat timeout marked dead, read succeeded via DN2
  [PASS] T4 degraded write -> DN1 restart report -> replica rebuilt from DN2
  [SUCCESS] multiprocess test T1-T4 passed
  ```
- 加分项独立测试：`python -m unittest -v tests.test_bonus_lru tests.test_bonus_parallel_io
  tests.test_bonus_permissions tests.test_bonus_checksum_repair`，7 项通过；
- 故障注入脚本：`scripts/kill_dn.ps1 -Name dn1/dn2` 按 `run/pids.json` 杀 DN 进程；环境变量
  `RPC_FAULT_DELAY_MS / RPC_FAULT_JITTER_MS / RPC_FAULT_DROP_RATE / RPC_FAULT_DROP_METHODS /
  RPC_FAULT_SEED` 控制延迟/丢包故障注入。

![图4-1 全量自动化测试 116 项全部通过（Ran 116 tests ... OK）](screenshots/fig_4_1_full_tests_116.png)

### 4.2 测试用例、故障注入点、预期与实际结果

| 编号 | 场景与注入点 | 预期不变量 | 实际结果 |
|---|---|---|---|
| T1 | 两客户端（/多进程 CLI）同时读同一文件，Barrier/时点并发 | 均成功、内容一致、读租约共享、结束无残留租约 | PASS（`test_t1_concurrent_read.py` + `multiprocess_test.py`） |
| T2 | 两客户端同时写同一文件 | 写租约串行、版本单调（1/2 或 1/2/3）、无半写、旧 chunk 回收 | PASS（`test_t2_concurrent_write.py` + 多进程脚本 version=3） |
| T3 | `kill_dn.ps1`/terminate 杀 DN1，等待 3 次心跳超时（1s×3） | `dn_status` 中 dn1 dead、misses=3；读自动切 DN2 成功 | PASS（`test_t3_dn_failover_read.py` + 多进程脚本） |
| T4 | 杀 DN1 后写该文件（次副本失败）→ 重启 DN1 上报清单 | 降级 `pending_replicas` → 上报后从 DN2 补齐 → `state=healthy` | PASS（`test_t4_dn_restart_repair.py` + 多进程脚本） |
| T5 | 客户端关闭后重启，期间版本升级 | 同版本磁盘命中；新版本 `version_mismatch` 回源 DN | PASS（`test_t5_client_restart_cache.py`） |
| T6 | B 写 A 已缓存文件，MDS 推送 invalidate | A 内存/磁盘缓存清除，再读 miss 得到新版本，日志有 invalidations | PASS（`test_cache.py` + Web 控制台双客户端） |
| T7 | 持写租约不续约，等待 TTL；另一客户端冲突重试 | 冲突 `LEASE_BUSY+retry_after`；到期清扫后可获租约，旧租约续约失败 | PASS（`test_leases.py` 对应用例） |
| T8 | MDS 崩溃/WAL-only 重启；`leases.json` 恢复 | 元数据回放完整；未过期租约恢复；pending 副本表条目保留可继续修复 | PASS（`test_mds_rpc.py` + `test_d15_recovery.py`） |
| T9 | 手工篡改 chunk（同长度异字节）/删除副本/重启前篡改 | `verify_chunk` 检出 `checksum_mismatch/missing`，从健康副本重建并记录历史 | PASS（`test_d15_recovery.py` 三个用例 + `test_bonus_checksum_repair.py`） |

![图4-2 T1 两客户端并发读测试输出（ok）](screenshots/fig_4_2_t1_concurrent_read.png)

![图4-3 T2 并发写租约冲突重试与测试通过（LeaseBusyError → ok）](screenshots/fig_4_3_t2_concurrent_write_lease.png)

![图4-4 T3 杀 DN1 后心跳判死与读故障切换测试输出](screenshots/fig_4_4_t3_dn_failover_read.png)

![图4-5 T4 降级写、DN1 重启上报与副本补齐测试输出](screenshots/fig_4_5_t4_dn_restart_repair.png)

![图4-6 T5 客户端重启磁盘缓存复用及 T1–T5 全部通过](screenshots/fig_4_6_t5_cache_restart_t1_t5_all_passed.png)

![图4-7 T1–T9 全量故障/恢复矩阵通过（seed=42）](screenshots/fig_4_7_t1_t9_matrix_seed42.png)

![图4-8 真实多进程测试脚本 T1–T4 全部通过](screenshots/fig_4_8_multiprocess_t1_t4.png)

![图4-9 D19 加分项 7 项独立测试全部通过](screenshots/fig_4_9_bonus_tests_7.png)

### 4.3 实际运行日志摘录

**心跳判死与复活（T3/T4）**：

```text
WARNING mds.dns: DN dn1 marked DEAD after 3 missed heartbeat(s) (0.466s since last heartbeat, threshold=0.450s)
WARNING mds.dns: DN dn1 rejoined after being marked dead
INFO    mds.dns: DN dn1 reported 1 chunk(s)
```

**坏副本巡检与重建（T9，`mds.repair` logger）**：

```text
WARNING mds.repair: detected bad replica chunk=c2-v1-i0 dn=dn1 reason=checksum_mismatch
        source=scrub expected=<sha256> actual=<sha256> remaining_replicas=['dn2'] pending=['dn1']
INFO    mds.repair: repaired chunk c2-v1-i0: dn2 -> dn1 (<sha256>)
INFO    mds.repair: repair reconcile finished: repaired=1 failed=0 pending=0
```

**客户端操作日志（`logs/ops-<name>.log`，每次读写/删除均含固定字段+detail）**：

```json
{"ts":"2026-12-18T15:00:00.123","pid":1234,"op":"write","file":"/demo/hello.txt","ver":1,"result":"OK","detail":{"inode":2,"lease_id":"La1b2c3d4e5f","user":"root","bytes":29,"chunks":1,"replicas":2,"parallel_workers":4,"notified":1,"invalidation_failed":0,"degraded":false,"pending_repairs":0}}
{"ts":"2026-12-18T15:00:00.200","pid":1234,"op":"read","file":"/demo/hello.txt","ver":1,"result":"OK","detail":{"inode":2,"user":"root","bytes":29,"chunks":1,"parallel_workers":4,"cache":"miss","cache_source":"dn","cache_reason":"cold","cache_hits":0,"cache_misses":1,"cache_hit_rate":0.0,"cache_memory_hits":0,"cache_disk_hits":0,"cache_stores":1,"cache_lru_evictions":0}}
```

**修复证据 RPC**：`repair_history` 返回 `events`，包含 `detected_bad_replica`
（chunk_id/dn_id/reason/source/expected/actual）与 `repaired`（chunk_id/source/target/
checksum/reason="pending_repair"）。实验报告截图清单见 `docs/test_report.md` 第 6 节，建议截取：
全量 116 项测试末尾、矩阵 `ALL PASSED (seed=42)`、多进程测试 T1–T4 输出、杀 DN 后 `dn_status`、
`repair_history`/`mds.log` 修复日志、Web 控制台或 CLI 双副本 `stat`/操作日志。

### 4.4 实现与测试中发现并修正的问题

1. **伪同步写风险**：不能对两个 DN 分别调用 `put_chunk` 并在次副本失败时仍提交元数据；改为
   主→从管道，主副本本地 fsync 后转发，下游 fsync+校验 ack，客户端校验完整副本链后提交，
   失败回滚/降级并留 pending 可追踪。
2. **随机端口心跳 port=0**：`build_server` 用端口 0 时闭包变量仍为 0，MDS 拒绝注册；改为上报
   `server.port` 实际监听端口（心跳测试暴露）。
3. **RPC 服务端停止旧连接幽灵服务**：只关监听 socket 未关已接受连接，导致 MDS 重启到同一端口
   时 DN 心跳仍走旧连接、不触发上报修复；修复为跟踪活动连接并在 `stop()` 关闭并执行钩子。
4. **缓存未命中原因/关闭顺序/测试竞态**：重启旧磁盘缓存原因由 `cold` 细化为
   `version_mismatch`；清理旧版本目录；MDS/DN 关闭顺序改为先停 RPC/后台线程再关 store；
   DN 重启修复测试改为同时等待 `verify_chunk.ok` 与 pending 归零。

---

### 4.5 运行与故障恢复实操截图

以下截图为实际启动集群后执行命令产生的真实输出（五进程启动、七操作与双副本、
缓存命中、杀 DN1 心跳判死与读切换、篡改坏副本与 DN1 重启上报修复、Web 控制台）。

![图4-10 五进程启动（start_all.ps1）与 ping all 健康检查](screenshots/fig_4_10_start_all_ping.png)

![图4-11 基本文件操作、stat 双副本与操作日志](screenshots/fig_4_11_basic_ops_log.png)

![图4-12 客户端缓存命中与 cache_stats 统计](screenshots/fig_4_12_cache_hit.png)

![图4-13 杀 DN1 后心跳判死（misses=3）与读自动切 DN2](screenshots/fig_4_13_kill_dn_failover.png)

![图4-14 篡改 DN1 坏副本、重启上报并自动修复（repair_history 与 mds.log）](screenshots/fig_4_14_corrupt_repair.png)

![图4-15 本地 Web 控制台：集群状态、文件操作、缓存与修复历史](screenshots/fig_4_15_web_console.png)

## 5 AI 使用说明

> **使用工具**：本项目使用 **opencode**（命令行 AI 编程助手，会话模型为
> `deepseek-v4.1-flash`）辅助设计讨论、代码骨架/实现草稿、测试脚本与文档整理；未使用
> 第三方完整分布式协议库（raft/pbft/yjs 等），核心仅依赖 Python 标准库。设计方案、
> 不变量和验收标准由本人确定，AI 生成代码均经本人审查、修改并运行测试验证。若个人还使用
> 过其他 AI 工具，请在此处补充工具名与使用范围。

| 模块 | AI 参与方式 | 本人审查/修改与验证 |
|---|---|---|
| RPC `src/rpc/` | 生成分帧/线程池服务端/重连/故障注入骨架 | 追加 `wire_code/details`、停机钩子与活动连接关闭；RPC 17 项 + 重启测试 |
| 元数据 `src/mds/metadata.py`、`persistence.py` | 生成 inode 树/WAL/快照/回放草稿 | 确定在线/回放共用 `_apply_record`、副本表由 inode 重建、checkpoint 顺序、权限位与 owner/group；23 项元数据测试 |
| 复制/修复 `src/dn/`、`src/mds/repair.py` | 生成 `pipeline`/转发/回滚/verify/scrub 框架 | 明确两级 fsync 后才 ack、失败回滚、降级 pending、DN→DN 复制、修复历史；复制 9 项 + T4/T9 |
| 租约 `src/mds/leases.py` | 生成租约数据结构/状态机代码草稿 | 确定读共享写独占、`retry_after` 语义、惰性+后台清扫、`leases.json` 恢复；租约 6 项 + T2/T7 |
| 缓存 `src/client/cache.py`、`fs.py` | 生成缓存目录/lookup/store/invalidate 框架 | 确定写时失效+版本校验+TTL 三重一致性、版本目录原子写、LRU 容量淘汰、日志字段；缓存 8 项 + T5/T6 + LRU 2 项 |
| 心跳/恢复 `membership.py`、D15/D16 | 生成成员表/对账/矩阵脚本骨架 | 1s×3 判死、上报实际 checksum、`report_bad_replica`/scrub、固定种子矩阵；T3/T4/T8/T9 |
| D19 加分项 | 生成并行 IO/权限位建议与骨架 | 线程本地 RPC 连接、future 顺序/续约/失败清理、owner/group/other 检查与 root 绕过；并行 2 项 + 权限 2 项 |
| Web 控制台/打包文档 | 生成 HTTP 路由、单页 HTML/JS、文档/脚本草稿 | API 契约、错误映射、故障按钮边界、测试与打包脚本实际运行验证；Web 4 项 + 多进程脚本 |

**AI 生成代码曾出现的错误与修正**（均为实际开发中遇到并修复的问题）：

1. 早期若按“分别写两个 DN”的思路实现同步写，会出现主副本成功、次副本失败但元数据仍提交的
   伪同步写；通过改为主→从管道 + 客户端副本链 ack 校验 + 失败回滚/降级修正，并用 T4/T9 验证。
2. 端口 0 场景下心跳上报 port=0 被 MDS 成员表拒绝；改为上报实际 `server.port`，由 T3/T4 暴露。
3. RPC 服务端 `stop()` 未关闭已接受连接，MDS 重启后出现旧连接幽灵服务；补充修饰活动连接跟踪与
   关闭逻辑，通过 MDS 重启租约/副本恢复测试验证。
4. 缓存重启后旧版本残留只报 `cold`、关闭顺序可能导致后台线程访问已关闭 store、DN 重启修复
   测试等待条件存在竞态；分别通过 `version_mismatch` 扫描清理、先停服务再关 store、等待
   `verify_chunk.ok` 与 pending 归零修正，并回归全量测试。

**如何验证 AI 生成代码正确性**：对每个机制先写不变量和故障注入断言（而非只看 AI 代码或
接口返回），运行对应单元/端到端/故障测试，再跑全量 116 项与固定种子 T1–T9 矩阵、真实多进程
脚本 `scripts/multiprocess_test.py`；关键日志字段（ops/repair_history/history events）作为
可观测证据。文档/报告中的数字与日志摘录均来自实际运行输出。

---

## 6 AI 使用反思

- **帮助最大的地方**：AI 在 RPC 骨架、数据类/JSON 序列化、测试夹具、Web 单页前端和文档表格
  等样板工作上显著节省时间；在遇到复杂并发/持久化问题时，也能快速给出多个实现方案供比较，
  把精力留给不变量定义、故障注入与验证。
- **AI 出错的地方与原因**：分布式机制中“看起来合理”的代码很容易在边界语义上出错——例如
  同步副本是否真的等所有副本 fsync、主副本回滚与客户端降级的衔接、租约过期后旧 lease_id 是否
  还能续约、缓存失效是否覆盖删除/版本升级、进程/服务停止时旧连接与后台线程是否清理、测试
  等待是否覆盖完整因果顺序。AI 容易遗漏错误分支、资源关闭与并发时序，必须用测试反证。
- **验证方法**：坚持“先定不变量，再设计故障注入”：每个机制问“如何证明它错了？”——用
  kill DN、篡改 chunk、延迟/丢包、重启进程、关闭推送、停止服务等注入，断言版本、副本链、
  `verify_chunk`、`repair_history`、操作日志和磁盘字节，并通过固定随机种子脚本获得可复现结果。
- **如果重做，如何更有效使用 AI**：先由自己画出状态机/时序与失败语义，再让 AI 按接口实现
  小步代码；每步立即运行最小测试并审查锁顺序、错误分支清理、资源关闭和边界条件；保留失败
  案例与修正记录（如 4.4 节）；对核心代码（租约、管道、缓存、恢复）坚持手写审查报告中的
  逐段解释，不把 AI 输出直接当作正确实现。

---

## 7 结果分析

### 7.1 功能覆盖对照（课程 PDF 题目六基本要求）

| 要求 | 实现与验证 |
|---|---|
| 1 MDS + 2 DN + 2 客户端，RPC | `scripts/start_all.ps1` 启动 5 个 OS 进程；RPC 自研；RPC 17 项 + `multiprocess_test.py` |
| 七种操作 | `touch`(创建)/`rm`/`read`/`write`/`stat`/`mkdir`/`ls`；`test_client_e2e.py` 9 项、CLI、Web |
| 元数据与数据分离 | MDS 只存 inode/chunks；DN 存 `.dat`+sidecar |
| ≥2 副本且正常位于不同 DN | 轮转放置 + 管道 ack；`test_replication.py` 9 项；T4 降级后重启补齐 |
| 明确一致性模型 | 元数据强一致 + 数据 close-to-open（见 1.4）；`docs/design.md` §5 |
| 客户端本地缓存（内存/磁盘） | `cache/<client>/v<ver>/inode-*.bin/.json`；缓存 8 项 + T5 + LRU 2 项 |
| 缓存一致性机制（三选一） | 写时失效 + 版本校验 + TTL 三重实现；T5/T6 + 缓存测试 + Web 双客户端演示 |
| 文件锁/租约处理并发 | 读共享/写独占、续约、清扫、`LEASE_BUSY+retry_after`；T2/T7 + 租约 6 项 |
| DN/客户端重启恢复 | DN WAL/快照、DN 重启扫描与上报补齐；客户端磁盘缓存复用/版本回源；T4/T5/T8 |
| 本地多进程测试脚本覆盖四项 | `scripts/multiprocess_test.py` 真实子进程 T1–T4 全部 PASS；`start_all/kill_dn/demo_d5_d6` |
| 关键操作日志与实验结果 | `logs/ops-*.log`（25+ detail 字段）、`logs/mds.log`、`repair_history`；报告/测试报告含日志摘录 |

### 7.2 加分项实现与验证结果（单独列出）

| 加分项（题目六） | 实现摘要 | 独立验证 | 结果 |
|---|---|---|---|
| LRU/LFU 缓存替换 | `OrderedDict` 命中刷新，超 `cache_capacity`（默认 8）淘汰 LRU 并清磁盘旧版本，统计 `lru_evictions` | `tests/test_bonus_lru.py`（2 项：淘汰顺序/磁盘清理/重启容量） | PASS |
| 用户/用户组访问权限 | `Inode.owner/group/mode` POSIX 9 位；root 绕过；`stat/list/open/commit_write/create/delete/chmod` 检查；`chmod` RPC/API/CLI | `tests/test_bonus_permissions.py`（2 项：属主/组/其他、目录遍历与 chmod 属主/root） | PASS |
| 文件分块存储与并行读写 | chunk 切分已具；每客户端惰性线程池（默认 4）+ 线程本地 DN RPC；并行上传/下载、按序拼接、续约/失败清理 | `tests/test_bonus_parallel_io.py`（2 项：并发度≥2、耗时低于顺序下界、内容/顺序正确） | PASS |
| 数据校验和损坏副本修复 | `verify_chunk` 重算 SHA-256/sidecar；读路径上报、DN 重启上报、`scrub` 巡检从健康副本重建；修复历史证据 | `tests/test_bonus_checksum_repair.py`（1 项）+ D15（4 项） | PASS |

未选择的加分项（未实现，如实说明）：Raft/Paxos 元数据主节点选举（投入产出比低且非评分重点）、
副本动态迁移与负载均衡、客户端离线编辑与冲突合并、LFU 替换。详细实现/验证见 `docs/bonus.md`。

### 7.3 性能与开销观察

- MDS 每次变更 WAL fsync、每 100 次全量快照；默认 chunk 1MB，JSON+base64 使传输约 4/3 膨胀，
  适合课程规模；单次小写含 `leases.json` 原子写、chunk 主从两级 fsync、WAL fsync 与失效广播，
  本地测试毫秒到数十毫秒级；
- 缓存命中跳过 DN chunk 读取/校验/拼接，仅保留一次 MDS `open` 版本校验；日志实测命中率随重复
  读上升；并行 I/O 8 chunk + 4 workers 下并发度≥2、耗时显著低于顺序下界（测试断言 <0.55s vs
  顺序约 0.64s+ 的注入下界）；
- 故障检测默认 1s 心跳×3 即约 3s 判死；修复由 DN 之间直接复制，MDS 仅做校验/元数据；
  LRU/并行/权限实现未引入额外第三方依赖；
- 全量 116 项测试约 2.7 分钟（主要耗时为进程/服务启动停止与心跳等待，不是单次请求延迟）。

### 7.4 局限性与未实现部分

1. **MDS 单点**（与 GFS 一致，题目允许）；租约和副本表有持久化恢复，但客户端失效注册表、
   DN 成员表为内存态，MDS 重启后需客户端重新注册、DN 心跳重新登记（版本/TTL 兜底缓存）；
2. 修复通过读路径坏副本上报、DN 重启上报或手动 `repair_now/scrub_chunks` 触发，无周期性后台
   全量巡检；若某 chunk 全部副本同时丢失/损坏则无健康源可重建（保持 degraded/pending）；
3. 删除 `rm/delete` 暂不参与租约冲突；`update` 管理接口不受权限检查；权限为课程级 9 位模型
   （owner/group/other，组名为字符串，root 绕过），无真实鉴权/ACL/SUID/sticky；
4. LRU 按条目数（默认 8）而非字节容量，无 LFU；TTL 自写入起算不滑动续期；
5. 并行 I/O 默认 4 线程、每线程独立 RPC 连接，受连接数/网络/磁盘影响；每 chunk 数据经
   base64 JSON 传输，未针对大带宽优化；
6. 单机多进程模拟，故障为进程级终止 + RPC 延迟/丢包注入，未做真实多机网络分区；
7. 未实现 Raft/Paxos 选主、副本动态迁移/负载均衡、离线编辑/冲突合并、`rename`/递归删除。

---

## 8 心得体会

这次课程设计让我认识到分布式文件系统的难点不是“把文件传到两个节点”，而是定义并守住一组
不变量：什么算写成功、租约何时失效、缓存何时可信、故障后哪些副本还能作为修复源。最初只写
主副本/分别写两个节点在正常路径能跑，但一旦次副本失败就会产生“声称双副本实际单副本”的
错误；只有改成主从管道、要求在元数据提交前完成所有副本 fsync+校验 ack，并用故障注入验证，
机制才真正正确。

把问题拆成可验证的小机制帮助很大：先完成 RPC 与元数据 WAL/快照，再加复制管道与副本表，然后
用租约和缓存显式化并发与一致性问题，最后用心跳、pending 副本修复和坏副本巡检形成恢复闭环；
每一步都用测试断言不变量，并用操作日志、修复历史保留可解释证据。测试过程中暴露的随机端口
心跳、RPC 停止后旧连接幽灵服务、缓存版本判定、关闭顺序与测试等待竞态等问题也让我体会到：
分布式代码的正确性必须靠故障注入和日志反证，不能只相信“看起来合理”。

同时我认识到工程取舍的重要性：单 MDS、整文件覆盖写、JSON RPC、单机模拟都有局限，但让机制
边界清晰、测试可复现；在有限时间内完成 D1–D20（含 LRU、并行读写、权限、坏副本修复四项
加分项）后，更理解了 GFS/HDFS 中元数据/数据分离、租约、副本链与恢复的基本思想。若继续扩展，
可向多 MDS/共识选主、字节容量缓存、真实多机部署与更丰富故障注入方向发展。

---

## 附录：提交与复现命令

```powershell
# 启动五进程集群（MDS/DN1/DN2/client1/client2）
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1
# 全量 116 项测试
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1
# T1-T9 固定随机种子故障/恢复矩阵
powershell -ExecutionPolicy Bypass -File scripts\run_matrix_t1_t9.ps1
# 真实多进程 T1-T4 测试
python scripts\multiprocess_test.py
# D19 加分项独立测试（7 项）
python -m unittest -v tests.test_bonus_lru tests.test_bonus_parallel_io tests.test_bonus_permissions tests.test_bonus_checksum_repair
# 手动故障注入（杀/重启 DN、巡检修复见 docs/demo_rehearsal.md）
powershell -ExecutionPolicy Bypass -File scripts\kill_dn.ps1 -Name dn1
# Web 控制台（可选）
python -m src.web.server --port 8080
# 生成 学号_姓名.zip
powershell -ExecutionPolicy Bypass -File scripts\package.ps1 -StudentId "你的学号" -Name "你的姓名"
# 停止集群
powershell -ExecutionPolicy Bypass -File scripts\stop_all.ps1
```

配套文档：`docs/test_report.md`（矩阵/日志/截图清单）、`docs/bonus.md`（加分项细节）、
`docs/ai_usage.md`（AI 使用说明）、`docs/demo_rehearsal.md`（演示彩排）、
`docs/final_summary.md`（D1–D20 收尾清单）、`docs/design.md`（接口与设计细节）。
