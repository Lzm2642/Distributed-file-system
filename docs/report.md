# 分布式文件系统课程设计实验报告（核心章节草稿）

> 对应题目：2026 年秋《分布式系统》课程设计题目（六）分布式文件系统  
> 实现语言：Python 3.10+（仅标准库）；通信方式：自研 TCP + 长度前缀 + JSON RPC  
> 本文档覆盖 D17–D18 要求的报告核心章节：需求分析与设计、实现细节、关键代码逐段解释、
> 测试与运行结果、结果分析等；第 5、6 章为 AI 使用说明/反思草稿，请结合本人实际情况删改。
> 测试原始数据、完整矩阵与日志摘录另见 `docs/test_report.md`，设计图与接口表见 `docs/design.md`。

---

## 摘要

本课程设计实现了一个元数据与数据分离的分布式文件系统：单个元数据服务器（MDS）管理
命名空间、inode 元数据、副本表、读写租约与客户端失效注册表；两个数据节点（DN）以
chunk 为单位存储文件数据，每个 chunk 保存 2 个副本；两个客户端服务与命令行客户端通过
自研 RPC 访问 MDS/DN。系统支持创建/删除/读取/写入/查看属性/创建目录/列出目录七类基本
操作，并在其之上实现了写时复制管道（主→从两级 fsync + checksum + ack + 失败回滚/降级
写）、per-file 读写租约与过期清扫、客户端内存 + 磁盘缓存（写时失效推送、打开时版本
校验、TTL 兜底）、DN 心跳故障检测与降级副本自动修复、MDS WAL/快照与租约状态恢复。
自动化测试共 116 项（含 D19 加分项 7 项），覆盖 T1–T9 并发、故障注入、缓存失效、租约超时、MDS 重启与坏副本
修复场景，全部通过；另外提供了一个只依赖标准库的本地 Web 控制台用于演示与答辩。

---

## 1 问题分析与设计思路

### 1.1 需求拆解与设计目标

题目要求可归纳为四组：

1. **基础功能**：1 个 MDS + 至少 2 个 DN + 至少 2 个客户端进程，节点之间采用 RPC；
   支持创建/删除/读取/写入/查看属性/创建目录/列出目录七种操作；元数据与数据分离；
   文件数据至少 2 个副本且正常情况下位于不同 DN。
2. **一致性与并发**：明确一致性模型；客户端本地缓存（内存或磁盘）；实现一种缓存一致性
   机制（TTL/写时失效/版本号校验）；支持简单文件锁或租约处理多客户端并发访问。
3. **持久化与容错**：DN 或客户端重启后可恢复已有文件和数据；两客户端同时读、同时写、
   单 DN 宕机读、DN 重启副本恢复等场景可复现。
4. **工程与测试**：本地多进程脚本、自动化测试、关键操作日志、实验报告。

设计原则为“**机制正确性 > 测试完整性 > 工业级性能**”：优先保证元数据不丢、写成功
必须数据落盘、故障可检测可恢复、不变量可用自动化测试证明；不追求 GFS 级别的大规模吞吐。

### 1.2 总体架构与进程划分

```
+----------------+        +----------------------------------------------+
| client CLI 1/2 |--RPC-->|  MDS  (port 8000)                            |
| DFSClient 库   |        |  命名空间/ inode / WAL / 快照                 |
| (含失效监听)   |        |  副本表 / 租约 / 客户端注册表 / DN 成员表     |
+-------+--------+        |  RepairManager / 失效广播                     |
        |                 +----------------------+-----------------------+
        | RPC                                    | RPC(心跳/上报/修复编排)
        v                                        v
+---------------------+                  +---------------------+
|  DN1 (port 8001)    |<---复制管道/修复-->|  DN2 (port 8002)    |
|  chunk 存储 + 校验和 |                  |  chunk 存储 + 校验和 |
|  heartbeat 线程      |                  |  heartbeat 线程      |
+---------------------+                  +---------------------+
```

| 组件 | 代码位置 | 职责 |
|---|---|---|
| RPC 框架 | `src/rpc/` | 4 字节大端长度 + UTF-8 JSON 分帧；线程池 TCP 服务端；客户端断线重连；故障注入；结构化错误码/details；停机钩子与连接关闭 |
| MDS | `src/mds/` | inode 树、路径解析、WAL + 快照、副本表、租约、客户端注册表、DN 心跳监控、修复编排 |
| DN | `src/dn/` | chunk 落盘（`.dat` + `.meta.json` sidecar）、SHA-256 校验、重启扫描恢复、主从复制管道、心跳与清单上报、修复源复制 |
| 客户端库 | `src/client/fs.py`、`cache.py`、`cli.py` | 七个文件操作、租约获取/续约/释放、分块上传/下载、缓存与失效监听、操作日志、CLI |
| Web 控制台（可选） | `src/web/` | 标准库 HTTP 服务 + 单页页面：状态、文件操作、缓存/日志、杀/重启 DN、巡检修复 |

### 1.3 RPC 与接口设计

RPC 帧格式为“4 字节大端长度 + JSON 对象”，请求 `{id, method, params}`，响应
`{id, ok, result}` 或 `{id, ok:false, error:{code, message, traceback?, details?}}`。
客户端为单连接 + 锁，调用超时/断连/丢包时关闭连接并在下次调用自动重连；服务端每连接
一个线程，可连续处理多个请求。为了让租约冲突携带结构化重试时间，服务端 dispatch 支持
异常上的 `wire_code` 与 `details` 字段透传（例如 `LEASE_BUSY` + `retry_after`）。

主要 MDS 接口：

| 方法 | 作用 |
|---|---|
| `mkdir/create/delete/stat/list/update` | 命名空间与基础元数据操作 |
| `replica_table/get_replicas/pending_repairs` | 副本表与待修复集合查询 |
| `open(path, mode, client_id, ttl)` | 获取读/写租约并返回最新 inode/version/chunks |
| `renew_lease/release_lease/list_leases/sweep_leases` | 租约续约、幂等释放、查看与清扫 |
| `commit_write(file_id, version, chunks, lease_id, client_id)` | 校验写租约与 `version=current+1`，提交元数据并广播失效 |
| `heartbeat_dn/report_chunks/dn_status` | DN 心跳、清单上报、成员状态查询 |
| `report_bad_replica/repair_now/scrub_chunks/repair_history` | 坏副本上报、巡检重建与修复证据 |
| `register_client/unregister_client/list_clients` | 客户端失效推送端点注册表 |

DN 接口：`put_chunk(chunk_id,data,checksum,pipeline)`、`get_chunk`、`delete_chunk`、
`stat_chunk/list_chunks/inventory`、`verify_chunk`、`replicate_chunk(chunk_id,target)`、`ping`。

### 1.4 一致性模型与关键取舍

| 层面 | 模型 | 实现依据 |
|---|---|---|
| 元数据（命名空间、size、version、chunks、副本表） | **强一致（线性一致）** | 单一 MDS + `RLock` 串行化所有变更；WAL `fsync` 后才返回；`version` 在 `commit_write` 中必须等于 `current+1` |
| 文件数据 | **close-to-open 一致性** | 写管道要求主/从均 `fsync + checksum` 并 ack 后才提交元数据；读每次经 `open` 取最新版本；缓存未命中/版本不符/TTL 过期回源 DN |
| 并发写 | **写租约独占串行化** | `open(w)` 独占；冲突返回 `LEASE_BUSY + retry_after`；租约过期可回收，避免死锁 |
| 并发读 | **读租约共享** | 多个 `open(r)` 可同时持有；与活跃写租约冲突 |
| 缓存一致性 | **写时失效为主 + 打开时版本校验兜底 + TTL 兜底** | MDS `commit_write`/`delete` 向已注册客户端推送 `invalidate`；每次读 `open` 返回版本比对；缓存条目带 TTL |
| 临时降级 | **可观察的降级写** | 次副本失败时只写主副本，chunk 记录 `pending_replicas`，副本表 `state=degraded`；DN 恢复上报后自动从健康副本补齐 |

关键取舍：

1. **MDS 单点**：题目允许，与 GFS 一致；失败语义清晰、实现简单，在“局限性”中说明。
2. **元数据/数据分离**：MDS 只保存 inode 与 chunk 列表/副本位置；chunk 原始字节只在 DN，
   MDS 不成为数据带宽瓶颈；修复时也是 DN→DN 复制，MDS 只编排。
3. **自研 RPC + 全量 JSON**：便于加日志、超时、故障注入和结构化错误；大文件按 chunk
   传输（默认 1MB，可用 `DFS_CHUNK_SIZE` 调小），本课程场景足够。
4. **租约而非永久锁**：持锁者失联时租约按 TTL 自动释放，从机制上消除永久阻塞（T7）。

---

## 2 实现细节

### 2.1 元数据模型与数据组织

`Inode` 字段：`id, name, parent_id, kind(dir|file), mode, size, version, mtime, ctime, chunks[]`。
根目录固定 `id=1`。每个目录在内存维护 `parent_id -> {name: inode_id}` 子项索引，启动时由
inode 列表重建。文件 `chunks` 元素结构：

```json
{"index":0,"chunk_id":"c2-v1-i0","size":64,"checksum":"<sha256>",
 "replicas":["dn1","dn2"],"pending_replicas":["dn1"]}
```

`pending_replicas` 仅在降级写（D12）或副本被判坏（D15）时出现，表示“应当补齐但当前不可信”
的副本；修复完成后由 `MetadataStore.update_chunk_replicas` 清除。

副本表由 `MetadataStore._replicas` 维护（`chunk_id -> 条目`），条目含
`inode_id/version/index/size/checksum/primary/replicas/pending_replicas/state`。它不单独
持久化，而是随 inode 的 `chunks` 走同一份快照 + WAL：启动回放后按 inode 重建副本表，
保证副本表与命名空间不会出现“只恢复一半”的分叉。

chunk 切分与放置由客户端完成：`new_version = version + 1`；
`chunk_id = c{inode_id}-v{version}-i{index}`；副本顺序为
`rotate(sorted(dn_ids), (inode_id + index) % n)[:R]`（默认 `R=2`），第 0 个是主副本，
其余形成复制管道顺序。由于 `inode+index` 轮转，相邻 chunk 的主副本会交替落在 DN1/DN2，
读写压力与修复源分布更均衡。

DN 本地存储布局：

```
data/dn/<dn_id>/chunks/
    <chunk_id>.dat          原始字节
    <chunk_id>.meta.json    {"chunk_id","size","checksum","created"}
```

写入采用两阶段：临时文件写→`flush+fsync`→`os.replace` 原子替换 `.dat`；随后同样原子写
sidecar；内存索引更新。读取时重新计算 SHA-256，与 sidecar 不符抛
`ChecksumMismatchError`（不覆盖记录的 checksum，避免把损坏“洗白”）。重启时扫描
`.dat` 重建索引；sidecar 缺失或 size 不一致则按实际文件重算并重写；清理 `.tmp-*` 与孤立
sidecar。

### 2.2 持久化格式与恢复流程

**MDS WAL 与快照**

- `wal.log` 每行一条 JSON 记录：`{seq, ts, op, ...}`，`op ∈ {mkdir, create, delete, update}`；
  追加写入后 `flush + fsync` 才返回成功；`update` 记录的 `fields` 为白名单字段
  `size/version/chunks/mtime/mode`。
- `snapshot.json` 结构：`{version, seq, next_inode_id, inodes[]}`，先写 `.tmp` 文件并
  `fsync`，再 `os.replace` 原子替换；checkpoint 完成后 `wal.reset()` 清空 WAL。
- 默认每 100 次变更自动 checkpoint；`checkpoint` RPC 可手动触发；关闭时若存在未
  checkpoint 变更则写快照。

**MDS 重启恢复流程**

```
① 读 snapshot.json：存在则恢复 inode、children 索引、next_inode_id、seq；
   不存在则初始化只含根目录的空命名空间
② 逐条回放 wal.log：跳过 seq ≤ snapshot.seq 的记录；seq 不连续仅告警；
   apply_record 失败则记错误并跳过该条（防止单条坏记录阻塞整个恢复）
③ 由 inode.chunks 重建副本表（含 pending_replicas / state）
④ 若发生过回放或首次启动：立即 checkpoint（写快照 + 清空 WAL）
```

**租约与客户端注册表**：`data/mds/leases.json` 保存未过期租约
`{lease_id, inode_id, owner, mode, ttl, acquired_at, expires_at}`，acquire/renew/release
/过期清扫时原子写（临时文件 + fsync + replace）；启动时用墙钟 `expires_at` 换算剩余 TTL
并转回单调 deadline，已过期项丢弃。客户端失效注册表是易失的：重启后客户端在下次操作
时重新注册，缓存一致性由打开时版本校验与 TTL 兜底。

**DN 重启恢复**：`DNStore._recover` 扫描 `chunks/`，以 `.dat` 为准重建索引；对每个
chunk 读取/修复 sidecar；清理临时文件和孤立 sidecar；心跳线程启动后上报清单。

### 2.3 租约状态机

```
                   acquire(r/w)
     (无租约) ───────────────────────► ACTIVE ──renew(owner, ttl)──┐
        ▲                                │  ▲                      │ 重置 deadline
        │ release(owner) /               │  └──────────────────────┘
        │ deadline 到达(惰性清扫/后台线程) │
        └────────────────────────────────┘
                                           │ open(冲突模式) / commit_write 校验失败
                                           ▼
                              LeaseBusyError(LEASE_BUSY,
                              details.retry_after, holders)
```

- 每个租约包含：`lease_id`、`inode_id`、`owner`（客户端进程唯一 id）、`mode(r|w)`、`ttl`、
  单调时钟 `acquired_mono/expires_mono`、墙钟 `acquired_wall`。
- 读共享：`open(r)` 只与同 inode 的活跃 `w` 租约冲突；写独占：`open(w)` 与同 inode 的
  任何活跃租约冲突。冲突时 `retry_after` 取所有冲突租约剩余 deadline 的最大值，并在
  `details.holders` 列出持有者，便于客户端/日志定位。
- 生命周期：`acquire` 生成租约（uuid 截断 12 位）→ 写 `leases.json`；`renew` 更新
  deadline；`release` 幂等（不存在返回 `released=false`）；每次租约操作前都会先
  `_sweep_locked` 清理过期项，MDS 另有后台清扫线程（默认 0.5s 扫一次），`server.stop()`
  钩子停止线程。
- 写路径一致性：`open(w)` 返回最新 `version`；`commit_write` 要求 `require_write`
  （租约存在、owner 匹配、mode=w、inode 匹配）且 `version == current + 1`，校验通过后
  提交元数据、释放写租约并广播失效。客户端在 `write` 的 `finally/except` 路径释放租约，
  避免失败导致文件被锁到 TTL 到期。
- 防死锁：客户端 `_open_with_retry` 在收到 `LEASE_BUSY` 时按
  `min(max(retry_after, 0.01), 0.1)` 周期轮询，最长等待 `lease_wait_timeout`（默认 5s）；
  未获取到租约时不持有任何锁，故不会形成循环等待。T2 中两客户端同时写会各自获得
  version 1/2 之一，最终版本单调、无半写。

### 2.4 复制管道、降级写与副本修复

**正常双副本写**：

```
client ──put_chunk(pipeline=[dn2])──► primary(dn1)
dn1: 本地 Store.put_chunk（校验+临时文件 fsync+replace+sidecar）→ 生成 meta
dn1: forward_put 调 dn2.put_chunk(pipeline=[])
dn2: 本地落盘+fsync+校验 → 返回 {replicas:["dn2"], checksum, fsynced:true, size}
dn1: 校验下游 ack 的 chunk_id/checksum/replicas → 返回 {replicas:["dn1","dn2"], fsynced:true,...}
client: 校验 acked == planned；收集所有 chunk 后 commit_write(version=current+1)
```

每一跳在本地完成 fsync、checksum 校验后才向上游 ack（二级 fsync）；客户端只有在主副本
汇总了全部下游 ack 后才提交 MDS 元数据，因此不会出现“只写主副本却声称同步写”的情况。
若下游转发/ack 失败，主副本删除本次刚写入的本地 chunk 回滚并抛 `ReplicationError`；
客户端若无法降级则清理所有已规划副本（幂等 `delete_chunk`），元数据保持旧版本不变。

**降级写（D12）**：主副本返回 `ReplicationError` 且主副本仍可达时，客户端改为
`pipeline=[]` 只写主副本；chunk 元数据记录实际 `replicas=[primary]` 与
`pending_replicas=[secondary]`，`commit_write` 在副本表标记 `state=degraded`。读路径按
`chunks[].replicas` 顺序访问，失败自动切下一副本。

**恢复闭环（D15）**：

1. DN 重启心跳上报前对本地 chunk 执行 `verify_chunk`，上报实际 checksum；MDS
   `report_chunks` 对副本表比较 `reported/expected/missing/extra/checksum_mismatches`，
   对 `missing`/`checksum_mismatch` 调用 `mark_bad_replica` 将其移入 `pending_replicas`；
2. 读路径 DN 返回 `ChecksumMismatchError` 或 reply 校验和不符时，客户端调用
   `report_bad_replica(chunk_id, dn_id, reason)`，MDS 标记并立即修复，同时客户端继续
   尝试下一副本；
3. `repair_now`/`scrub_chunks` 触发 `RepairManager.scrub()`，对副本表全部存活副本调用
   `verify_chunk`，检测缺失/大小不符/校验和损坏；
4. `RepairManager.reconcile()` 选存活健康源 DN，令其 `replicate_chunk(chunk_id,target)`
   直接读本地校验后 `put_chunk` 到目标 DN（幂等覆盖），成功后
   `update_chunk_replicas` 恢复 `replicas`、清除 `pending_replicas`，并记录
   `repair_history` 的 `detected_bad_replica` / `repaired` 事件与日志。

### 2.5 客户端缓存与失效

缓存目录布局（每个客户端独立 `cache/<name>`）：

```
cache/<client>/v<version>/inode-<inode_id>.bin   # 文件字节
cache/<client>/v<version>/inode-<inode_id>.json  # path,inode,version,size,checksum,cached_at
```

- 内存缓存 `dict[path] -> entry`，磁盘缓存按版本目录存放，读不匹配的版本永远不会命中；
- 每次 `read` 先 `open(path,"r")` 取得最新 inode/version（顺带读租约），再按
  `(canonical_path, inode_id, version)` 查缓存；未命中才按 metadata chunks 读 DN、校验并
  `store` 写回内存与磁盘（原子临时文件+replace）；
- 命中/未命中原因：`hit`（source=memory/disk）、`miss`（`cold`/`version_mismatch`/
  `ttl_expired`/`corrupt_cache`）；命中率与 memory/disk 命中、stores、invalidations 写入
  读操作日志 `detail`，并在客户端关闭时汇总；
- 写时失效：`DFSClient` 启动临时失效监听 RPC 并 `register_client`，`commit_write`/文件
  `delete` 成功后 MDS 向已注册端点推送 `invalidate(file_id, version)`，客户端清理内存
  条目和该 inode 所有版本的磁盘文件；推送超时/失败只记录不影响已提交元数据；
- 版本校验兜底：即使推送丢失（例如客户端未注册/离线），下一次 `open` 返回 version 与缓存
  不符时淘汰旧条目并回源；`T5` 中客户端重启后磁盘复用旧缓存，新版本写入后再打开出现
  `version_mismatch` 并读取新数据；
- TTL 兜底：条目 `cached_at` 超过 `cache_ttl`（默认 5s）时同样淘汰回源，更新 `cached_at`；
- 缓存损坏防护：磁盘 meta/bin 读取时校验 path/inode/version/size/SHA-256，不通过则删除
  并回源，不会把损坏缓存返回给调用方。

### 2.6 心跳与故障检测

DN 启动时（`mds_port` 已配置）运行后台心跳线程：每 `heartbeat_interval`（默认 1s）调用
`heartbeat_dn(dn_id, host, port, chunks, total_bytes)`；首次心跳/复活/`needs_report=True`
时随后调用 `report_chunks` 上报清单（上报前逐 chunk `verify_chunk` 取实际 checksum）。
MDS `DNMonitor` 用单调时钟 `last_seen` 记录最近心跳，计算
`misses = min(miss_limit, int(elapsed // interval))`；当 `elapsed >= interval * miss_limit`
（默认 `1s × 3 = 3s`）将 DN 标记 `dead` 并写 WARNING 日志；dead→alive 转回时设置
`needs_report=True` 触发重新上报。测试通过 `dn_status` 检查 `alive/dead/misses/
heartbeat_age/reported_count`。RPC 服务端 `stop()` 时关闭所有已接受连接与后台线程，避免
测试/重启场景旧连接幽灵服务。

---

## 3 关键代码解释（D17–D18 核心）

> 以下代码均摘自当前仓库，行号对应本报告写作时的源文件；为节省篇幅删除了少量日志与
> 类型细节，保留关键控制流。建议结合 `src/` 源文件对照阅读。

### 3.1 WAL 回放与快照

**(1) WAL 追加与损坏尾部修复**（`src/mds/persistence.py:41-94`）

```python
class WalLog:
    def append(self, record: dict) -> None:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        self._fh.write(line + "\n")
        self._fh.flush()
        if self.fsync:
            os.fsync(self._fh.fileno())
        self.last_seq = int(record.get("seq", self.last_seq))

    def replay(self) -> list[dict]:
        records, bad_tail, good_offset, offset = [], False, 0, 0
        with open(self.path, "rb") as fh:
            while True:
                raw = fh.readline()
                if not raw:
                    break
                offset += len(raw)
                if not raw.strip():
                    good_offset = offset
                    continue
                try:
                    record = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    bad_tail = True          # 只可能是尾部（顺序写）
                    break
                if not isinstance(record, dict):
                    bad_tail = True
                    break
                records.append(record)
                good_offset = offset
        if bad_tail:
            self._fh.close()
            with open(self.path, "r+b") as fh:
                fh.truncate(good_offset)     # 截断到最后一个完整记录
            self._fh = open(self.path, "a", encoding="utf-8", newline="\n")
        return records
```

逐段解释：

- `append`：每条 WAL 记录是一行紧凑 JSON。`write` 后先 `flush` 再 `fsync`，这是 MDS
  “返回成功即持久”的边界；`last_seq` 记录已写序号，供测试/恢复检查。
- `replay` 用二进制逐行读取，避免半行 UTF-8 解码问题；`good_offset` 指向最近一个完整
  合法记录的结束位置。遇到非法 JSON、非对象或截断行时设置 `bad_tail` 并停止，因为 WAL
  是追加写的，损坏之后不可能再有合法记录。
- 若发现坏尾，关闭当前句柄、以 `r+b` 打开并 `truncate(good_offset)`，再重新以追加模式
  打开；这样系统在“进程在写半行时被杀”后能恢复到损坏前状态，并继续接受新变更，而不是
  每次启动都卡在同一条坏记录上。坏尾只损失未完成 fsync 的最后一个请求，已确认成功的
  请求不受影响。

**(2) 启动加载快照 + 回放 WAL**（`src/mds/metadata.py:147-181`）

```python
def _load(self) -> None:
    snapshot = load_snapshot(self.snapshot_path)
    if snapshot is not None:
        self._restore_snapshot(snapshot)
    else:
        self._init_root()

    replayed = 0
    for record in self._wal.replay():
        seq = int(record.get("seq", 0))
        if seq <= self._seq:
            continue                              # 快照已覆盖
        if seq != self._seq + 1:
            self.logger.warning("WAL sequence gap: expected %s, got %s",
                                self._seq + 1, seq)
        try:
            self._apply_record(record)
        except MetadataError as exc:
            self.logger.error("skipping invalid WAL record seq=%s: %s", seq, exc)
            continue
        replayed += 1

    self._rebuild_replica_table()
    if replayed or snapshot is None:
        self._checkpoint_locked()                 # 写快照并清空 WAL
```

逐段解释：

- 若存在 `snapshot.json`，`_restore_snapshot` 校验根目录、父节点存在、重名等约束后恢复
  `_inodes/_children/_next_id/_seq`；否则初始化只含根目录（id=1）的空命名空间。
- 遍历 `wal.replay()` 的每条记录：`seq <= snapshot.seq` 的跳过，避免重复应用快照已覆盖
  的操作；`seq` 不连续仅告警（说明中间可能丢过一条，但不阻塞后续可解释记录）；单条
  `MetadataError` 记日志并跳过，坏记录不会阻止整个 MDS 启动。
- 回放结束后调用 `_rebuild_replica_table()` 由所有 inode 的 `chunks` 重建副本表索引
  （含 `pending_replicas`/`state`），确保副本表与元数据一致；若发生过回放或首次启动，
  立即 `_checkpoint_locked()` 把内存状态写成新快照并清空 WAL，缩短下次启动时间。
- `_apply_record`（`metadata.py:606-645`）被**在线变更路径与 WAL 回放路径共用**：在线
  操作先构造 record 调用 `_apply_record` 再 `_append`，回放时只调用 `_apply_record`。
  同一份状态机代码避免“在线逻辑改了、回放逻辑漏改”导致恢复结果不一致；其中
  `mkdir/create` 校验 id/父目录/重名，`delete` 同步移除 `children`、inode 与副本表
  条目，`update` 只接受白名单字段并 `_sync_replicas_for_inode`，最后 `_seq` 取最大值。
- `_append`（`metadata.py:600-604`）在追加 WAL 后若达到 `checkpoint_every`（默认 100）
  自动 checkpoint；`_checkpoint_locked`（`metadata.py:586-598`）用
  `save_snapshot`（临时文件 fsync + `os.replace`）原子替换快照，然后 `wal.reset()`。
  “WAL 先写、新快照后替换、旧 WAL 再清空”的顺序保证任意崩溃点都能重放出完整状态。

### 3.2 主从复制管道

**(1) 客户端分块与管道发起**（`src/client/fs.py:489-559`，节选）

```python
opened = self._open_with_retry(path, "w")      # 拿写租约
lease = opened["lease"]
info = opened["inode"]
inode_id = int(info["id"])
old_chunks = info.get("chunks") or []
new_version = int(info["version"]) + 1
lease_ttl = float(lease.get("ttl") or LEASE_TTL_SECONDS)
last_renew = time.monotonic()

pieces = [data[i:i + self.chunk_size] for i in range(0, len(data), self.chunk_size)] if data else []
new_chunks = []
degraded_chunks = 0
for index, piece in enumerate(pieces):
    checksum = hashlib.sha256(piece).hexdigest()
    chunk_id = f"c{inode_id}-v{new_version}-i{index}"
    replicas = self._place_chunk(inode_id, index)   # [primary, secondary, ...]
    payload = base64.b64encode(piece).decode("ascii")
    uploaded.append({"chunk_id": chunk_id, "replicas": replicas})
    primary = replicas[0]
    degraded_chunk = False
    try:
        reply = self._dn(primary).call(
            "put_chunk", chunk_id=chunk_id, data=payload,
            checksum=checksum, pipeline=self._pipeline_hops(replicas),
        )
    except RemoteError as exc:
        if exc.code != "ReplicationError" or len(replicas) <= 1:
            raise
        degraded_chunk = True
        reply = self._dn(primary).call(
            "put_chunk", chunk_id=chunk_id, data=payload,
            checksum=checksum, pipeline=[],        # 降级：仅主副本
        )
    acked = list((reply or {}).get("replicas") or [])
    expected_acked = [primary] if degraded_chunk else replicas
    if acked != expected_acked:
        raise ClientError(..., code="REPLICA_ACK_INCOMPLETE")
    pending_targets = [dn_id for dn_id in replicas if dn_id not in acked]
    chunk_meta = {"index": index, "chunk_id": chunk_id, "size": len(piece),
                  "checksum": checksum, "replicas": acked}
    if pending_targets:
        chunk_meta["pending_replicas"] = pending_targets
        degraded_chunks += 1
    new_chunks.append(chunk_meta)
    if time.monotonic() - last_renew >= lease_ttl / 2.0:
        lease = self._mds.call("renew_lease", lease_id=lease["lease_id"],
                               client_id=self.client_id)
        last_renew = time.monotonic()
```

逐段解释：

- 先 `open(w)` 取得写租约，后续所有新 chunk 使用 `new_version = old_version + 1` 命名，
  因此旧版本与并发读看到的旧元数据不会混用同一 chunk id。`uploaded` 在真正发请求前
  就记录规划副本，失败清理时连“部分写入”的副本也能幂等删除。
- `_place_chunk`（`fs.py:179`）按 `(inode_id + index) % n` 轮转选择副本顺序；列表首项
  作为主副本，其余通过 `_pipeline_hops` 转成 `{dn_id, host, port}` 跳表传给主副本。
  客户端只与主副本通信，不直接给次副本发 `put_chunk`。
- 正常路径主副本返回 `replicas == planned`；若错误码为 `ReplicationError`（说明主副本
  已完成本地校验/落盘尝试但下游失败并已回滚）且计划副本数 >1，则降级为 `pipeline=[]`
  重试只写主副本，并在 chunk 元数据写入 `pending_replicas`（计划中未 ack 的节点）。
  其它错误（如本地校验和不符、主副本不可达）不会伪装成降级，直接进入失败清理。
- `acked != expected_acked` 时不把“半 ack”当成成功，避免元数据声称有 2 个副本而实际只
  有 1 个；长上传按 `ttl/2` 周期 `renew_lease`，避免大文件上传超过 TTL 丢掉写租约。
- 循环结束后调用 `commit_write`（`fs.py:575-584`），携带 `file_id/version/chunks/
  lease_id/client_id`；失败时 `except`（`fs.py:585-601`）对普通错误删除 `uploaded`
  所有副本并释放租约；若提交阶段是传输层超时/断连（`commit_attempted` 且
  `RPCConnectionError/RPCTimeoutError`），无法判断 MDS 是否已经提交，此时保留已上传
  chunk 以免破坏可能已提交的新版本（宁可短暂留下无引用孤儿 chunk，也不删除已提交数据）。
  成功后删除 `old_chunks`（覆盖写回收旧版本全部副本），记录操作日志。

**(2) 主副本落盘、转发与回滚**（`src/dn/server.py:94-141`）

```python
@server.method
def put_chunk(chunk_id, data, checksum=None, pipeline=None):
    hops = normalize_pipeline(pipeline, self_dn_id=dn_id)
    payload = _decode_chunk_payload(data)
    meta = store.put_chunk(chunk_id, payload, expect_checksum=checksum)
    replicas = [dn_id]

    if hops:
        try:
            downstream = forward_put(
                dn_id, chunk_id, data, checksum, hops, timeout=RPC_TIMEOUT,
            )
        except Exception as exc:
            try:
                store.delete_chunk(chunk_id)      # 回滚本地副本
            except Exception:
                server.logger.exception("failed to roll back local chunk %s on %s",
                                         chunk_id, dn_id)
            if isinstance(exc, ReplicationError):
                raise
            raise ReplicationError(
                f"replication from {dn_id} failed for chunk {chunk_id}: {exc}"
            ) from exc
        replicas.extend(downstream["replicas"])

    reply = dict(meta)
    reply.update({"dn_id": dn_id, "replicas": replicas,
                  "fsynced": bool(getattr(store, "fsync", True))})
    return reply
```

逐段解释：

- `normalize_pipeline` 在任何落盘前校验跳表：每跳必须含 `dn_id/host/port`、端口合法、
  不能包含自身或重复节点，避免错误管道写成半截数据；`_decode_chunk_payload` 校验
  base64 合法性。
- **先本地写**：`store.put_chunk` 校验 chunk id/大小、计算 SHA-256、与期望 checksum 比对，
  然后两阶段原子写 `.dat` + sidecar（`DNStore._write_atomic`，`storage.py:345`：临时文件
  write→flush→`os.fsync`→`os.replace`）。这一步完成时本地副本已持久化，但还没有向
  上游 ack。
- **再转发下游**：`forward_put` 向下一跳发送同一 chunk 与剩余管线；若下游任何一步失败，
  主副本删除本地刚写入的 chunk（回滚），并抛 `ReplicationError`。这保证客户端不会再
  看到“主副本回滚了但上游以为成功”的中间态；客户端收到 `ReplicationError` 后可以
  选择降级只写主副本（重新一次 `put_chunk pipeline=[]`）。
- 成功时 `replicas` 是 `[本节点] + 下游返回的副本链`，回复中 `fsynced` 反映本地是否
  执行了 fsync。客户端要求 `acked` 与计划完全一致才认为该 chunk 双副本同步完成，
  因而元数据提交前两个 DN 都完成了本地 fsync 与 checksum 校验（两级 fsync）。

**(3) 管道转发与 ack 校验**（`src/dn/replication.py:55-108`）

```python
def forward_put(self_dn_id, chunk_id, data_b64, checksum, pipeline, *, timeout=RPC_TIMEOUT):
    hop = pipeline[0]
    next_dn = hop["dn_id"]
    remaining = pipeline[1:]
    client = RPCClient(f"{self_dn_id}->{next_dn}", hop["host"], hop["port"], timeout=timeout)
    try:
        reply = client.call(
            "put_chunk", chunk_id=chunk_id, data=data_b64,
            checksum=checksum, pipeline=remaining,
        )
    except Exception as exc:
        raise ReplicationError(
            f"replication {self_dn_id}->{next_dn} failed for chunk {chunk_id}: {exc}"
        ) from exc
    finally:
        client.close()

    if not isinstance(reply, dict):
        raise ReplicationError(...)
    replicas = reply.get("replicas")
    if not isinstance(replicas, list) or not replicas or replicas[0] != next_dn:
        raise ReplicationError("... invalid replica ack ...")
    if checksum is not None and str(reply.get("checksum", "")).lower() != str(checksum).lower():
        raise ReplicationError("... checksum mismatch ...")
    if reply.get("chunk_id") not in (None, chunk_id):
        raise ReplicationError("... acked wrong chunk ...")
    return reply
```

逐段解释：

- 取跳表第一项为下一跳，剩余部分 `remaining` 继续下传，从而支持 `primary → secondary
  → tertiary` 的链式复制；每跳都是同一个 `put_chunk` 协议。
- 捕获所有下游异常（连接失败、超时、远端 `RemoteError`）统一包装成
  `ReplicationError`，上游主副本据此回滚；`finally` 关闭临时 RPC 连接，避免每次复制
  泄漏 socket。
- 对下游返回做三重校验：必须是对象；`replicas` 非空且首项等于下一跳节点 id；返回的
  checksum 与请求一致、chunk_id 未错配。任何无效 ack 都当作复制失败回滚，不把
  不可信的回复当作同步成功。
- 主副本收到 downstream 回复后把 `downstream["replicas"]` 拼到本地副本列表前面，
  因此 `[dn1] + [dn2]` 得到 `["dn1","dn2"]`；客户端再核对一次与计划列表相同。

### 3.3 租约状态机代码

**(1) 获取租约与冲突判定**（`src/mds/leases.py:284-348`，节选）

```python
def acquire(self, inode_id, mode, owner, *, ttl=None) -> dict:
    mode = normalize_mode(mode)
    owner = str(owner or "anonymous")
    inode_id = int(inode_id)
    lease_ttl = self._ttl(ttl)
    with self._lock:
        now = time.monotonic()
        self._sweep_logged(self._sweep_locked(now))      # 惰性清理过期租约
        active = [lease for lease in self._leases.values()
                  if lease.inode_id == inode_id]
        if mode == "r":
            conflicts = [lease for lease in active if lease.mode == "w"]
        else:
            conflicts = active                           # 写与任何读写租约冲突
        if conflicts:
            retry_after = max(lease.expires_mono - now for lease in conflicts)
            holders = [{"lease_id": lease.lease_id, "owner": lease.owner,
                        "mode": lease.mode,
                        "expires_in": round(max(0.0, lease.expires_mono - now), 3)}
                       for lease in conflicts]
            raise LeaseBusyError(
                f"file inode {inode_id} is busy ({mode} lease conflicts "
                f"with {len(conflicts)} active lease(s)); retry after ...",
                retry_after=retry_after, inode_id=inode_id, mode=mode,
                holders=holders,
            )
        lease = Lease(
            lease_id=f"L{uuid.uuid4().hex[:12]}",
            inode_id=inode_id, owner=owner, mode=mode, ttl=lease_ttl,
            acquired_mono=now, expires_mono=now + lease_ttl,
            acquired_wall=time.time(),
        )
        self._leases[lease.lease_id] = lease
        self._save_locked()                              # 原子持久化 leases.json
        return lease.to_dict(now)
```

逐段解释：

- 入口先规范化模式（`read/r/ro → r`，`write/w → w`）并解析 ttl；全程在
  `self._lock`（RLock）内，多个 MDS 工作线程同时 `open` 时不会出现竞态。
- `_sweep_locked` 遍历 `_leases`，把 `expires_mono <= now` 的租约删除并返回；调用方
  通过 `_sweep_logged` 写日志并在有清理时持久化 `leases.json`。因此即使后台清扫线程
  没来得及跑，下一次 `acquire/renew/release` 也会把过期租约视作不存在。
- 冲突规则用两行代码表达：读租约只与同 inode 的写租约冲突；写租约与同 inode 的任何
  活跃租约冲突（这保证共享读时不会插入写）。`retry_after` 取所有冲突租约剩余时间的
  最大值（对多个读租约而言需要等最久者过期或释放），并通过 `LeaseBusyError` 的
  `wire_code="LEASE_BUSY"` 与 `details.holders` 发给客户端（`rpc/server.py:181` 取
  `wire_code/details` 序列化）。
- 无冲突时生成 `Lease`，用单调时钟记录 `acquired_mono/expires_mono`（不受系统墙钟跳变
  影响），同时记录墙钟 `acquired_wall` 用于对外展示与 `leases.json` 恢复；`_save_locked`
  使用临时文件 + fsync + os.replace 原子写入，保证 MDS 崩溃重启后未过期租约仍可恢复。

**(2) 续约、释放与提交前校验**（`src/mds/leases.py:350-433`）

```python
def renew(self, lease_id, *, owner=None, ttl=None) -> dict:
    with self._lock:
        now = time.monotonic()
        self._sweep_logged(self._sweep_locked(now))
        lease = self._leases.get(str(lease_id))
        if lease is None:
            raise LeaseNotFoundError(f"lease expired or unknown: {lease_id}")
        if owner is not None and lease.owner != str(owner):
            raise LeaseOwnershipError(...)
        lease.ttl = self._ttl(ttl if ttl is not None else lease.ttl)
        lease.expires_mono = now + lease.ttl
        self._save_locked()
        return lease.to_dict(now)

def release(self, lease_id, *, owner=None) -> dict:
    with self._lock:
        now = time.monotonic()
        self._sweep_logged(self._sweep_locked(now))
        lease = self._leases.get(str(lease_id))
        if lease is None:
            return {"released": False, "lease_id": str(lease_id)}
        if owner is not None and lease.owner != str(owner):
            raise LeaseOwnershipError(...)
        del self._leases[lease.lease_id]
        self._save_locked()
        return {"released": True, "lease_id": lease.lease_id,
                "inode_id": lease.inode_id, "mode": lease.mode}

def require_write(self, lease_id, *, inode_id, owner=None) -> Lease:
    with self._lock:
        now = time.monotonic()
        self._sweep_logged(self._sweep_locked(now))
        if not lease_id:
            raise LeaseNotFoundError("commit_write requires a write lease_id")
        lease = self._leases.get(str(lease_id))
        if lease is None:
            raise LeaseNotFoundError(...)
        if owner is not None and lease.owner != str(owner):
            raise LeaseOwnershipError(...)
        if lease.mode != "w":
            raise LeaseModeError(...)
        if lease.inode_id != int(inode_id):
            raise LeaseOwnershipError(...)
        return lease
```

逐段解释：

- `renew` 先清扫过期租约再查 id：已过期的租约无法“续活”，客户端必须重新 `open`（对应
  T7：持有者不续约，租约到期后被回收，旧 lease_id 续约返回 `LeaseNotFoundError`）。
  owner 不匹配拒绝续约，防止其他客户端盗用 lease_id；续约把 `expires_mono` 重置为
  `now + ttl` 并持久化。
- `release` 对未知/已过期 lease_id 返回 `released=false`，使客户端 `finally` 释放幂等；
  owner 不匹配抛 `LeaseOwnershipError`；成功删除并持久化。
- `require_write` 是 `commit_write` 的守门人：必须提供 lease_id、租约存在未过期、
  owner 匹配、mode 为写、inode 一致，五重检查通过才允许提交元数据。任何一项失败都
  不会更新元数据。
- 与 MDS 提交路径配合（`src/mds/server.py:246-301`）：

```python
def commit_write(file_id, version, chunks, lease_id=None, client_id=None):
    inode_id = int(file_id)
    new_version = int(version)
    leases.require_write(lease_id, inode_id=inode_id, owner=client_id)
    info = store.stat_by_id(inode_id)
    expected = int(info["version"]) + 1
    if new_version != expected:
        raise VersionConflictError(...)
    # 校验 chunks 结构、size 并统计 degraded_chunks（含 pending_replicas 的 chunk 数）
    ...
    result = store.update(inode_id,
                          {"size": total_size, "version": new_version, "chunks": chunks})
    leases.release(lease_id, owner=client_id)
    invalidations = broadcast_invalidate(file_id=inode_id, path=None, version=new_version)
    result["lease_released"] = True
    result["invalidations"] = invalidations
    result["degraded"] = degraded_chunks > 0
    result["degraded_chunks"] = degraded_chunks
    return result
```

这里 `version` 必须严格等于当前版本 +1（不是“不小于”），即使租约机制失效也能拦截
并发提交造成的版本跳跃/覆盖；`store.update` 写 WAL 成功后才释放租约并向所有注册客户端
广播失效。若 `commit_write` 在某一步抛错，租约不会被这里释放，由客户端 `except/finally`
调用 `release_lease` 兜底，确保失败不会把文件白锁 TTL。

**(3) 客户端等待重试**（`src/client/fs.py:266-285`）

```python
def _open_with_retry(self, path: str, mode: str) -> dict:
    deadline = time.monotonic() + self.lease_wait_timeout
    while True:
        try:
            return self._open_once(path, mode)
        except RemoteError as exc:
            if exc.code != "LEASE_BUSY":
                raise
            now = time.monotonic()
            if now >= deadline:
                raise
            retry_after = None
            details = getattr(exc, "details", None)
            if isinstance(details, dict):
                retry_after = details.get("retry_after")
            delay = LEASE_RETRY_POLL
            if isinstance(retry_after, (int, float)) and retry_after > 0:
                delay = min(max(float(retry_after), 0.01), 0.1)
            time.sleep(min(delay, max(0.0, deadline - now)))
```

逐段解释：客户端只在收到 `LEASE_BUSY` 时进入重试循环，其它错误直接抛出；利用服务端
返回的 `retry_after` 作为上界但把轮询间隔限制在 `[0.01, 0.1]s`，因为持有者通常会提前
`release`（不等 TTL 到期），短轮询可让 T2 两个并发写很快串行完成；总等待超过
`lease_wait_timeout`（默认 5s）后抛出最后一次 `LEASE_BUSY`。由于等待期间客户端没有
持有任何租约，不会与另一客户端形成循环等待。

### 3.4 缓存校验与失效代码

**(1) 缓存查找：版本、TTL、磁盘完整性三重校验**（`src/client/cache.py:178-275`，节选）

```python
def lookup(self, path, inode_id, version):
    path, inode_id, version = str(path), int(inode_id), int(version)
    now = time.time()
    reason = None
    with self._lock:
        entry = self._memory.get(path)
        if entry is not None:
            if int(entry["inode_id"]) != inode_id or int(entry["version"]) != version:
                del self._memory[path]
                self._delete_disk_entry(entry["inode_id"], entry["version"])
                self._stats["evictions"] += 1
                reason = "version_mismatch"
            elif self.ttl <= 0 or (now - float(entry["cached_at"])) > self.ttl:
                del self._memory[path]
                self._delete_disk_entry(entry["inode_id"], entry["version"])
                self._stats["evictions"] += 1
                self._stats["ttl_evictions"] += 1
                reason = "ttl_expired"
            else:
                self._stats["hits"] += 1
                self._stats["memory_hits"] += 1
                return bytes(entry["data"]), "memory", None

        meta_path, bin_path = self._disk_paths(version, inode_id)
        if not os.path.exists(meta_path):
            stale_versions = self._disk_versions_for_inode(inode_id, exclude_version=version)
            if stale_versions:
                for stale_version in stale_versions:
                    self._delete_disk_entry(inode_id, stale_version)
                    self._rmdir_if_empty(stale_version)
                    self._stats["evictions"] += 1
                if reason is None:
                    reason = "version_mismatch"
            self._stats["misses"] += 1
            return None, None, reason or "cold"

        try:
            with open(meta_path, "r", encoding="utf-8") as fh:
                meta = json.load(fh)
            if (int(meta["inode_id"]) != inode_id
                    or int(meta["version"]) != version
                    or str(meta["path"]) != path):
                raise ValueError("metadata does not match the requested file")
            with open(bin_path, "rb") as fh:
                data = fh.read()
            size = int(meta["size"])
            checksum = str(meta["checksum"])
            cached_at = float(meta["cached_at"])
            if len(data) != size:
                raise ValueError(f"size mismatch (meta {size}, file {len(data)})")
            if hashlib.sha256(data).hexdigest() != checksum:
                raise ValueError("checksum mismatch")
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            self._delete_disk_entry(inode_id, version)
            self._stats["evictions"] += 1
            self._stats["misses"] += 1
            return None, None, "corrupt_cache"

        if self.ttl <= 0 or (now - cached_at) > self.ttl:
            self._delete_disk_entry(inode_id, version)
            self._stats["evictions"] += 1
            self._stats["ttl_evictions"] += 1
            self._stats["misses"] += 1
            return None, None, "ttl_expired"

        self._memory[path] = {... "data": data}
        self._stats["hits"] += 1
        self._stats["disk_hits"] += 1
        return data, "disk", None
```

逐段解释：

- 全部缓存命中判断在 `self._lock` 下完成，避免与失效推送线程并发修改内存/磁盘索引。
- 内存条目校验 `inode_id` 与 `version`：路径未变但版本已升级时淘汰旧条目，记
  `version_mismatch`；TTL 过期（`now - cached_at > ttl`）淘汰旧条目，记
  `ttl_expired`。命中返回 `(data, "memory", None)`。
- 当前版本磁盘 meta 不存在时，扫描同 inode 旧版本目录：若发现旧版本残留则清理并把
  未命中原因标为 `version_mismatch`（例如客户端重启后 MDS 版本已升级，旧磁盘缓存不可用）；
  否则返回 `cold`。这避免了“重启客户端仍读旧版本”的误命中。
- 磁盘读取时校验 meta 的 `path/inode_id/version` 与文件 `size/SHA-256` 全部一致才
  算命中；不一致视为 `corrupt_cache`，删除坏条目并回源 DN，防止磁盘损坏或旧 meta 导致
  错误数据返回。
- 磁盘命中后把条目录入内存并记 `disk_hits`；磁盘条目超 TTL 同样删除并回源。`self.ttl <= 0`
  直接将 TTL 视为立即过期，便于测试/禁用缓存。

**(2) 缓存写入与失效**（`src/client/cache.py:278-352`，节选）

```python
def store(self, path, inode_id, version, data):
    ...
    checksum = hashlib.sha256(data).hexdigest()
    entry = {"path": path, "inode_id": inode_id, "version": version,
             "size": len(data), "checksum": checksum,
             "cached_at": now, "data": data}
    with self._lock:
        self._memory[path] = entry
        self._stats["stores"] += 1
        try:
            self._cleanup_old_versions(inode_id, version)
            meta_path, bin_path = self._disk_paths(version, inode_id)
            self._write_atomic(bin_path, data)          # 临时文件 + os.replace
            meta = {k: entry[k] for k in
                    ("path", "inode_id", "version", "size", "checksum", "cached_at")}
            self._write_atomic(meta_path, json.dumps(meta, ...).encode("utf-8"))
            self._stats["disk_stores"] += 1
        except OSError as exc:
            self.logger.warning("failed to persist cache entry ...")
    return entry

def invalidate(self, *, inode_id=None, path=None) -> int:
    with self._lock:
        memory_removed = 0
        ...
        if inode_id is not None:
            target = int(inode_id)
            for key, entry in list(self._memory.items()):
                if int(entry["inode_id"]) == target:
                    del self._memory[key]
                    memory_removed += 1
            disk_removed = self._delete_disk_all_versions(target)
        else:
            disk_removed = 0
        evicted = memory_removed + disk_removed
        self._stats["invalidations"] += 1
        self._stats["invalidations_evicted"] += evicted
        ...
        return evicted
```

逐段解释：

- `store` 先更新内存，再原子写磁盘：写 `.bin` 与 `.json` 都用临时文件 `os.replace`，
  避免进程中断留下半写缓存；写前 `_cleanup_old_versions` 清理同 inode 旧版本目录，
  磁盘只保留最新版本。`checksum` 用于下次读取校验，不是信任本地文件的捷径。
- `invalidate` 按 `inode_id` 删除该 inode 的全部内存条目与所有 `v*/inode-<id>.*`
  磁盘文件（同 inode 可能残留多个旧版本），同时更新失效计数；返回 `evicted` 给 MDS
  失效广播结果和客户端日志。
- 客户端读路径（`src/client/fs.py:622-675`）在 `read` 开始时先 `_ensure_registered()`
  与 `_open_with_retry(path,"r")`，用 MDS `open` 返回的最新 `version` 调
  `cache.lookup`；命中则跳过 DN 读取，未命中才按 `chunks[].replicas` 调
  `_fetch_chunk` 并从 DN 校验 SHA-256/size，随后 `cache.store` 写回；最后 `record`
  的 detail 写入 `cache/cache_source/cache_reason/cache_hits/cache_misses/
  cache_hit_rate/cache_memory_hits/cache_disk_hits/cache_stores`，同时通过
  `release_lease` 释放读租约。
- MDS 失效广播（`src/mds/server.py:97-145`）在 `commit_write` 成功和文件 `delete`
  后遍历 `ClientRegistry` 中的端点，使用短超时 RPC 调 `invalidate(file_id, version)`；
  单个客户端不可达只记入 `invalidations.failed` 和日志，不影响已完成的元数据提交，
  因为缓存还有打开时版本校验与 TTL 两层兜底。

### 3.5 恢复闭环代码片段（D15 补充）

**(1) 心跳超时判定**（`src/mds/membership.py:181-205`，节选）

```python
def _sweep_locked(self, now_mono: float) -> list[str]:
    newly_dead = []
    deadline = self.interval * self.miss_limit
    for record in self._records.values():
        if record.status != "alive":
            continue
        elapsed = max(0.0, now_mono - record.last_seen_mono)
        record.misses = min(self.miss_limit, int(elapsed // self.interval))
        if elapsed >= deadline:
            record.status = "dead"
            record.misses = self.miss_limit
            record.needs_report = True
            newly_dead.append(record.dn_id)
            self.logger.warning("DN %s marked DEAD after %d missed heartbeat(s) ...",
                                record.dn_id, self.miss_limit, elapsed, deadline)
    return newly_dead
```

这里用单调时间差换算“丢失心跳次数”，避免网络抖动/系统时钟回拨；dead 节点会置
`needs_report=True`，在它恢复心跳时回复 `needs_report`，驱使 DN 重新上报启动扫描得到的
chunk 清单。后台线程周期清扫 + 每次状态查询前 `_sweep_locked`，保证 `dn_status` 读到的
状态是即时的。

**(2) 坏副本巡检与重建**（`src/mds/repair.py:294-365`，节选）

```python
def scrub(self) -> dict:
    with self._lock:
        verified, detected, verify_failures = 0, [], []
        alive = self.membership.alive_endpoints()
        for entry in self.store.replica_table()["chunks"]:
            chunk_id = str(entry["chunk_id"])
            for dn_id in list(entry.get("replicas") or []):
                if dn_id not in alive:
                    continue
                try:
                    reply = self._verify_on(dn_id, alive[dn_id], chunk_id)
                except Exception as exc:
                    verify_failures.append({...})
                    continue
                verified += 1
                if reply.get("ok"):
                    continue
                reason = reply.get("reason") or (
                    "missing" if not reply.get("present") else "checksum_mismatch")
                info = self.mark_bad_replica(
                    chunk_id, dn_id, reason,
                    expected=reply.get("expected"), actual=reply.get("actual"),
                    source="scrub",
                )
                if info.get("event") is not None:
                    detected.append(info["event"])
        reconcile_result = self.reconcile()
        return {"verified": verified, "detected": detected,
                "verify_failures": verify_failures, **reconcile_result}
```

`_verify_on` 远程调用 DN `verify_chunk`（`DNStore.verify_chunk` 重算磁盘 SHA-256 与
sidecar 比较，返回 `reason=missing/size_mismatch/checksum_mismatch`）。`mark_bad_replica`
把坏副本从 `replicas` 移到 `pending_replicas`（写 WAL 持久化）并记录
`detected_bad_replica` 历史；`reconcile` 选存活源 DN 通过 `replicate_chunk` 覆盖重建，
成功后 `update_chunk_replicas` 清除 pending 并记录 `repaired` 事件。测试 T9 验证了
“读路径发现坏副本→自动修复”和“手动 scrub 修复缺失/损坏副本”两条路径，并通过
`repair_history` 与 `mds.repair` 日志给出证据。

---

## 4 测试与运行情况

### 4.1 测试环境与命令

- 环境：Windows + PowerShell 5.1；Python 3.13.12；仅标准库；
- 全量测试：`powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1`，共 **116 项**
  全部通过（`Ran 116 tests ... OK`）；
- T1–T5 一键脚本：`scripts\run_t1_t5.ps1`，5 项通过；
- T1–T9 全矩阵：`scripts\run_matrix_t1_t9.ps1`，固定 `RPC_FAULT_SEED=42`、
  `PYTHONHASHSEED=42`，13 个目标全部通过并输出
  `T1-T9 MATRIX: ALL PASSED (seed=42)`；
- 故障注入：`scripts\kill_dn.ps1 -Name dn1/dn2` 按 `run/pids.json` 杀 DN 进程；
- 报告数据：`docs/test_report.md` 包含完整矩阵表、116 项分类统计、日志摘录和截图清单；
  D19 加分项独立验证见 `docs/bonus.md`，D20 AI 说明/彩排见 `docs/ai_usage.md`、
  `docs/demo_rehearsal.md`。

### 4.2 测试矩阵 T1–T9 预期 / 实际结果

| 编号 | 场景 | 故障注入 | 预期不变量 | 实际结果 |
|---|---|---|---|---|
| T1 | 两客户端并发读同一文件 | 双线程 Barrier 同步 | 均成功、内容一致、读租约共享、结束无残留租约 | 通过（`tests/test_t1_concurrent_read.py`） |
| T2 | 两客户端并发写同一文件 | 双线程 Barrier 同步 | 写租约串行、版本为 1/2、无半写、旧 chunk 回收 | 通过（`tests/test_t2_concurrent_write.py`） |
| T3 | kill DN1 后读 | 杀 DN1，等待 3 次心跳超时 | DN1 标记 dead（misses=3），读自动切 DN2 成功 | 通过（`tests/test_t3_dn_failover_read.py`） |
| T4 | DN1 重启后副本恢复 | 停 DN1→降级写→重启上报 | pending 登记→上报清单→从 DN2 补齐→healthy | 通过（`tests/test_t4_dn_restart_repair.py`） |
| T5 | 客户端重启缓存 | 关闭并新开客户端，期间写新版本 | 未变版本磁盘命中；新版本 `version_mismatch` 回源 DN | 通过（`tests/test_t5_client_restart_cache.py`） |
| T6 | 缓存写时失效 | B 写 A 已缓存文件 | MDS 推送 invalidate，A 内存/磁盘缓存清除，再读新版本 | 通过（`test_cache.py` 对应用例） |
| T7 | 租约超时释放 | 持写租约不续约等待 TTL | 他人 `LEASE_BUSY+retry_after`；到期后获锁，旧租约续约失败 | 通过（`test_leases.py` 对应用例） |
| T8 | MDS 重启恢复 | 模拟崩溃/WAL 回放、`leases.json` 恢复 | 元数据完整、租约恢复、pending 副本表保留并可继续修复 | 通过（`test_mds_rpc.py`、`test_d15_recovery.py`） |
| T9 | 坏副本修复 | 篡改 chunk/删除副本/DN 重启前篡改 | detect→mark pending→从健康源重建；日志与历史可证 | 通过（`test_d15_recovery.py` 三个用例） |

### 4.3 关键日志与问题修正

**修复日志摘录**（来自 `mds.repair` logger / `repair_history`）：

```text
WARNING mds.repair: detected bad replica chunk=c2-v1-i0 dn=dn1 reason=checksum_mismatch
        source=scrub expected=<sha256> actual=<sha256> remaining_replicas=['dn2'] pending=['dn1']
INFO  mds.repair: repaired chunk c2-v1-i0: dn2 -> dn1 (<sha256>)
INFO  mds.repair: repair reconcile finished: repaired=1 failed=0 pending=0
```

**心跳日志摘录**：

```text
WARNING mds.dns: DN dn1 marked DEAD after 3 missed heartbeat(s) (0.466s since last heartbeat, threshold=0.450s)
WARNING mds.dns: DN dn1 rejoined after being marked dead
INFO  mds.dns: DN dn1 reported 1 chunk(s)
```

**测试过程中发现并修复的典型问题**：

1. **随机端口下心跳上报 port=0**：`build_server` 以端口 0 启动后闭包变量 `port` 仍是 0，
   MDS DNMonitor 拒绝端口越界；改为上报 `server.port`（监听后的实际端口）。这类问题
   单看接口看不出来，必须通过真实 RPC 心跳测试才能暴露。
2. **RPC 服务端停止后旧连接幽灵服务**：`RPCServer.stop()` 只关闭监听 socket，已接受的
   客户端连接线程未关闭；测试重启 MDS 到同一端口时，DN2 心跳继续走旧连接而不会注册到
   新 MDS，导致修复等待源 DN 超时。修复为服务端跟踪活动连接并在 `stop()` 中
   `shutdown+close`，再触发停机钩子。
3. **测试时序竞态**：DN 重启上报修复场景中，测试先等待 `pending_repairs==0` 再检查
   `verify_chunk`；但“心跳已注册”和“report_chunks 完成修复”之间存在窗口，初始 pending
   为 0 时可能过早断言。改为同时等待 `verify_chunk.ok` 与 pending 为 0 后稳定通过。
4. **缓存未命中原因不准确**：客户端重启后旧版本磁盘缓存存在、当前版本不存在时原先
   只记 `cold`；补充扫描旧版本残留并清理后记录 `version_mismatch`，让 T5 与日志字段
   真正反映“打开时版本校验淘汰旧缓存”。
5. **MDS/DN 关闭顺序**：最初先关 store 再停 RPC/心跳线程，后台线程可能访问已关闭
   store；调整为 `server.stop()` 先停 RPC、租约清扫、DN 监控/心跳，再 checkpoint/关闭
   store。

### 4.4 可复现演示

`scripts\start_all.ps1` 启动五进程（MDS + 2 DN + 2 client service，DN 带心跳）；随后可运行
`scripts\demo_d5_d6.ps1` 展示基本操作与操作日志，或启动 Web 控制台
`python -m src.web.server --port 8080` 在浏览器中完成文件操作、缓存命中、杀/重启 DN、
巡检修复和日志查看（详细步骤见 README）。

---

## 5 AI 使用说明（D20 前置草稿，请按实际使用情况核对）

> 以下为可直接使用的披露模板；请根据你实际使用 AI 的对话与修改过程补充/删改，确保
> 真实性。课程评分中“AI 使用说明与反思”占 10%，建议保留具体错误与修正过程。

| 模块/文件 | AI 参与情况 | 人工设计与验证 |
|---|---|---|
| RPC 框架 `src/rpc/` | 参考/生成骨架：分帧、线程池服务端、客户端重连、FaultConfig 初稿 | 追加 `wire_code/details`、`add_shutdown_hook`、活动连接关闭；由 RPC 单测与重启测试验证 |
| 元数据 `src/mds/metadata.py`、`persistence.py` | 辅助整理 inode 树、WAL/快照读写与恢复流程 | 确定 `_apply_record` 在线/回放共用、副本表由 inode 重建、checkpoint 顺序；由 23 项元数据测试与 MDS 重启测试验证 |
| 复制管道 `src/dn/replication.py`、`dn/server.py` | 辅助编写 `pipeline` 协议、`forward_put` 与校验代码 | 明确“二级 fsync 后才 ack 客户端”的不变量、失败回滚、降级 pending 与 repaired 副本表；通过 `kill secondary`、T4/T9 和故障测试矩阵验证 |
| 租约 `src/mds/leases.py` | 辅助实现租约数据结构与状态机初稿 | 确定读共享/写独占判定、`retry_after` 语义、惰性+后台清扫、`leases.json` 风险与恢复；由 T2/T7、lease 测试验证 |
| 缓存 `src/client/cache.py`、`fs.py` | 辅助编写缓存目录、lookup/store/invalidate 框架 | 确定三重一致性（写时失效/版本校验/TTL）、版本目录与原子写、命中率日志字段；由 T5/T6 与缓存测试验证 |
| 心跳/修复 `membership.py`、`repair.py`、`membership` RPC | 辅助实现成员表、对账与修复编排 | 确定 3 次超时判定、上报实际 checksum、`report_bad_replica`/`scrub`、修复历史与 MDS 重启恢复；由 T3/T4/T8/T9 验证 |
| Web 控制台 `src/web/` | 辅助生成 HTTP 路由与单页 HTML/CSS/JS 框架 | 确定后端客户端池、API 契约、错误映射、DN 杀/重启安全边界；由 `test_web_console.py` 4 项测试验证 |

**AI 曾出现的错误/需警惕点及修正**：

1. 早期方案若只在每个 DN 上独立调用 `put_chunk`，会出现“主副本成功、次副本失败但客户端
   仍提交元数据”的伪同步写；最终改为主 → 从管道，要求下游 ack 且客户端核对整个副本链
   后才 `commit_write`，失败清理/降级均显式记录 pending。
2. 心跳测试初期以 `port=0` 上报导致 DN 无法注册，修复为上报实际监听端口。
3. RPC 服务端停止未关闭已接受连接，导致 MDS 重启测试出现旧连接幽灵服务，修复为服务端
   跟踪并关闭活动连接。
4. 缓存未命中原因与关闭顺序等小缺陷均通过新增/强化测试暴露后修正（见 4.3 节）。

**验证方法**：每项 AI 辅助代码都配合最小可复现测试（单元/端到端/故障注入），运行
`scripts\run_tests.ps1` 116 项全量测试与 `scripts\run_matrix_t1_t9.ps1` 固定种子矩阵；
关键不变量（写成功必双副本 ack、版本单调、租约冲突 retry_after、缓存版本/TTL、坏副本
重建）均以断言而非人工观察验证。

---

## 6 AI 使用反思（草稿，请结合个人体会修改）

- **帮助最大处**：AI 适合快速搭出 RPC 骨架、数据类/JSON 序列化、缓存目录与测试夹具等
  样板代码，显著减少重复劳动；也适合把设计文档/测试报告整理成结构化表格，帮助在有限
  时间内把精力集中在一致性不变量与故障恢复验证上。
- **最容易出错处**：分布式机制的细节（同步写是否真的等所有副本 fsync、租约过期/释放
  是否会产生死锁、缓存失效是否漏掉所有路径、重启后旧连接/旧状态的处理）不能只靠
  “看起来合理”的生成代码，必须以测试和日志反证。例如管道降级后必须在副本表留下可
  追踪的 pending 与修复路径，否则“降级”等价于静默丢副本。
- **验证方法**：坚持“先定不变量，再写故障测试”的顺序：对每个机制问“如何证明它错了？”
  用 `kill DN`、篡改 chunk、延迟/丢包、重启进程、关闭推送等故障注入，断言版本、
  副本链、`verify_chunk`、`repair_history`、操作日志字段与磁盘字节，而不是只看接口返回。
- **改进建议**：AI 生成代码应小步提交、逐步测试；对涉及并发/持久化的改动要检查
  锁顺序、关闭顺序、错误分支的清理路径；报告与测试中保留失败案例和修正记录（如本报告
  4.3 节），这比只展示最终成功结果更能体现真实工程过程。

---

## 7 结果分析

### 7.1 功能覆盖与正确性

| 题目/方案要求 | 覆盖情况 | 证据 |
|---|---|---|
| 1 MDS + 2 DN + 2 客户端进程、RPC | 完成 | `start_all.ps1`、`ping all`、RPC 17 项测试 |
| 七种文件/目录操作 | 完成 | `test_client_e2e.py` 9 项、CLI、Web 控制台 |
| 元数据/数据分离 | 完成 | MDS 仅存 inode/chunks；DN 存 `.dat`+sidecar；`docs/design.md` |
| 至少 2 个副本且不同 DN | 完成 | 放置轮转 + 管道 ack 校验；`test_replication.py` 9 项 |
| 一致性模型声明 | 完成 | 元数据强一致 + close-to-open；`docs/design.md` §5 |
| 客户端缓存（内存/磁盘） | 完成 | `cache/<client>/v<ver>/inode-*.bin/.json`；缓存 8 项 + T5 |
| 缓存一致性机制 | 完成 | 写时失效 + 版本校验 + TTL 三重；T6/T5/缓存测试 |
| 文件锁/租约 | 完成 | 读写租约、续约、清扫、`LEASE_BUSY+retry_after`；T2/T7/租约 6 项 |
| 重启恢复 | 完成 | MDS WAL/快照/leases.json、DN 重启扫描与上报、副本补齐；T4/T8/T9 |
| 多进程测试与脚本 | 完成 | `start_all/stop_all/demo_d5_d6/kill_dn/run_t1_t5/run_matrix_t1_t9` |
| 日志/报告 | 完成 | `logs/ops-*.log`、`logs/mds.log`、`docs/test_report.md`、本报告 |

### 7.1.1 D19 加分项结果

| 加分项 | 实现摘要 | 独立验证 | 结果 |
|---|---|---|---|
| LRU 缓存替换 | `OrderedDict` 命中刷新；超 `cache_capacity`（默认 8）淘汰最久未用并清除其磁盘文件；统计 `lru_evictions` | `tests/test_bonus_lru.py`（2 项：命中更新热度、磁盘清理、重启容量恢复） | PASS |
| 分块并行读写 | 每客户端惰性线程池（默认 4）；线程本地 DN RPC；写并行上传/续约/失败清理，读并行取块按索引拼接 | `tests/test_bonus_parallel_io.py`（2 项：并发度≥2、耗时低于顺序下界、内容/顺序正确） | PASS |
| 校验和坏副本修复 | D15 `verify_chunk` + `report_bad_replica`/`scrub` + 健康源复制覆盖重建 + 历史证据 | `tests/test_bonus_checksum_repair.py`（1 项）+ D15（4 项） | PASS |
| 简单权限位 | `Inode.owner/group/mode`；owner/group/other rwx 判定；root 绕过；文件/目录/遍历/chmod 检查 | `tests/test_bonus_permissions.py`（2 项：属主/组/其他、目录遍历、chmod 属主/root） | PASS |

详见 `docs/bonus.md`。加分项仍是规模受控的课程级实现：LRU 按条目数而非字节容量，
权限无真实认证/ACL，并行受 MDS/DN 连接数影响。

### 7.2 性能与开销分析（定性 + 实测观察）

- **吞吐**：MDS 每次变更 `fsync` WAL、每 100 次全量写快照；默认 1MB chunk，
  JSON+base64 传输使带宽膨胀约 4/3，适合课程规模与正确性演示，不适合高并发大吞吐场景。
- **延迟**：单次小文件写包含：MDS 写租约（`leases.json` 原子写）+ 若干 chunk 主从两级
  fsync + MDS WAL fsync + 失效广播；在本地测试中单测/端到端均为毫秒到数十毫秒量级，
  全量 116 项约 2.7 分钟（其中大量为进程内服务启动/停止与心跳等待，不是单次请求延迟）。
- **缓存收益**：命中时跳过所有 DN chunk 读取与 SHA-256/解码/拼接，只保留一次 MDS
  `open` 版本校验；缓存命中率日志可直接统计（如连续两次读命中率 0.5、前 N 次可升至
  接近 1）；代价是每次读仍需一次轻量 MDS RPC 以满足 close-to-open 语义。
- **租约开销**：`open/commit_write` 在 MDS 内存锁内完成，主要是 `leases.json` 原子写
  的一次文件操作；冲突重试采用有界短轮询，避免忙等与长阻塞。
- **故障检测/修复**：默认 1s 心跳、3 次超时即 3s 判死；修复数据在 DN 之间直接传输，
  MDS 只做校验与元数据更新，不成为修复带宽瓶颈；scrub 为 O(存活副本 chunk 数) 的
  全量校验，本课程用于按需触发而非高频后台执行。

### 7.3 局限性

1. MDS 单点：进程/机器故障时集群不可用，依赖 WAL/快照/leases.json 在重启后恢复；
2. 租约/失效端点/成员表在 MDS 内存中（租约另有状态文件），客户端失效端点与 DN 成员
   需重启后重新注册/心跳；
3. 修复无周期性后台全量巡检（通过读路径上报、DN 重启上报或 `repair_now` 触发）；若
   某 chunk 的全部副本同时丢失/损坏则无健康源可重建；
4. `rm/delete` 暂不参与租约冲突，元数据 mutation 在 MDS 内部串行但未对删除与并发写做
   类似写租约的隔离；
5. 缓存无 LRU/LFU 容量淘汰（仅 TTL/版本/失效清理），Web 控制台/CLI 为单机多进程模拟，
   无安全认证/权限控制/分块并行吞吐优化；
6. 故障注入与测试以单机进程为边界，网络分区用进程级故障 + RPC 丢包模拟，未做真实
   多机网络实验。

---

## 8 心得体会（草稿，请结合个人实际修改）

这次课程设计让我体会到分布式文件系统的难点不在于“把文件传到两个节点”，而在于定义
并守住一组不变量：什么算写成功、租约何时失效、缓存何时可信、故障后哪些副本还能作为
源。实现过程中最容易犯的错误是把“正常路径能跑”当作“机制正确”，例如只写主副本、
失效路径遗漏删除、重启后旧状态残留等，只有通过故障注入和日志证据才能发现。

把大问题拆成可验证的小机制非常有帮助：先做 RPC 与元数据 WAL/快照，再加复制管道与
副本表，然后用租约与缓存把并发和一致性问题显式化，最后用心跳、pending 修复和坏副本
巡检形成恢复闭环；每个阶段都用自动化测试固定不变量，并用操作日志/修复历史留存证据。
同时我也认识到工程上的取舍：单 MDS、整文件覆盖写、JSON RPC、单机模拟都有明显局限，
但在课程范围内它们让机制边界清晰、故障可复现，后续如有更多时间可向多 MDS、分块并行、
权限控制和容量替换策略扩展。

---

## 附录 A：核心文件与章节对应

| 主题 | 源文件 | 本报告章节 |
|---|---|---|
| WAL/快照/元数据恢复 | `src/mds/metadata.py`、`src/mds/persistence.py` | 2.2、3.1 |
| 复制管道/降级/修复 | `src/dn/server.py`、`src/dn/replication.py`、`src/mds/repair.py`、`src/dn/storage.py` | 2.4、3.2、3.5 |
| 租约状态机 | `src/mds/leases.py`、`src/mds/server.py`、`src/client/fs.py` | 2.3、3.3 |
| 缓存与失效 | `src/client/cache.py`、`src/client/fs.py`、`src/mds/clients.py` | 2.5、3.4 |
| 心跳与成员 | `src/mds/membership.py`、`src/dn/server.py` | 2.6、3.5 |
| 测试与矩阵 | `tests/`、`scripts/run_*.ps1`、`docs/test_report.md` | 4 |
| Web 控制台（可选） | `src/web/`、`tests/test_web_console.py` | 4.4、README |

## 附录 B：一键复现命令

```powershell
# 启动五进程集群
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1
# 基本操作日志演示
powershell -ExecutionPolicy Bypass -File scripts\demo_d5_d6.ps1
# 全量 116 项测试
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1
# T1-T9 故障恢复矩阵（固定种子）
powershell -ExecutionPolicy Bypass -File scripts\run_matrix_t1_t9.ps1
# Web 控制台（可选）
python -m src.web.server --port 8080
# 停止集群
powershell -ExecutionPolicy Bypass -File scripts\stop_all.ps1
```
