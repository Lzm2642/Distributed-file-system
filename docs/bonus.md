# D19 加分项实现与验证

本文件对应实施方案 D19：按性价比实现四项加分功能，并给出**每项独立验证结果**。
全量测试与矩阵见 `docs/test_report.md`（当前共 **116 项测试**全部通过）。

| 加分项 | 实现位置 | 配置/入口 | 独立验证 |
|---|---|---|---|
| LRU 缓存替换 | `src/client/cache.py` | `DFS_CACHE_CAPACITY` / `--cache-capacity` | `tests/test_bonus_lru.py`（2 项）PASS |
| 校验和坏副本修复 | `src/dn/storage.py`、`src/mds/repair.py`、`src/mds/server.py` | `verify_chunk` / `repair_now` / `report_bad_replica` | `tests/test_bonus_checksum_repair.py`（1 项）+ `tests/test_d15_recovery.py` PASS |
| 文件分块并行读写 | `src/client/fs.py` | `DFS_PARALLEL_WORKERS` / `--parallel-workers`（默认 4） | `tests/test_bonus_parallel_io.py`（2 项）PASS |
| 简单权限位（属主/属组/其他） | `src/mds/metadata.py`、`src/mds/server.py`、`src/client/fs.py`、`src/client/cli.py` | `DFSClient(user=, groups=, group=)`；CLI `--user/--groups/--mode`；`chmod` | `tests/test_bonus_permissions.py`（2 项）PASS |

---

## 1. LRU 缓存替换

### 实现

- `ClientCache` 的内存缓存由 `dict` 改为 `collections.OrderedDict`，容量
  `capacity` 默认 `CACHE_CAPACITY=8`（可用 `DFS_CACHE_CAPACITY=4` 或客户端参数
  `cache_capacity` 调整，最小 1）。
- 命中时 `move_to_end(path)` 刷新热度；写入新条目或从磁盘回填后 `move_to_end`；
  如果 `len(memory) > capacity`，反复 `popitem(last=False)` 淘汰最久未使用条目，
  同时删除该 inode 的所有磁盘版本文件，并累计 `stats["lru_evictions"]`。
- 读操作日志新增 `cache_lru_evictions` 字段，关闭时缓存汇总日志输出
  `lru_evictions` 与 `memory_entries/capacity`。

### 验证（`tests/test_bonus_lru.py`）

1. `test_lru_evicts_least_recently_used_entry_and_disk_files`：容量 2；读 A、B 后
   再读 A（A 变为最近使用），读 C 应淘汰 B（而非 A），断言 B 的
   `v1/inode-<id>.json/.bin` 已删除、A/C 文件仍在、`lru_evictions=1`；随后读 B
   为 `miss/cold` 并淘汰 A、`lru_evictions=2`；第三次读 B 命中内存、值不再增加。
2. `test_lru_capacity_restored_client_and_disk_touch`：客户端重启后仍保持容量 2，
   从磁盘加载 A/B 后 touch A，写入 C 淘汰 B 的磁盘文件且 `lru_evictions=1`。

结果：**2 项全部 PASS**（LRU 顺序、磁盘清理、统计字段均验证）。

---

## 2. 校验和坏副本修复

D15 已实现并接入 D19：

- `DNStore.verify_chunk` 重算磁盘 `.dat` 的 SHA-256 与 sidecar 比较，区分
  `missing` / `size_mismatch` / `checksum_mismatch`；
- 读路径遇到 `ChecksumMismatchError` 或 reply 校验不符时客户端调用 MDS
  `report_bad_replica`；MDS 标记 `pending_replicas` 并从健康副本经
  `replicate_chunk` 覆盖重建；
- DN 重启 `report_chunks` 上报实际 checksum，`repair_now/scrub_chunks` 可主动
  巡检全部存活副本；`repair_history` / `mds.repair` 日志记录
  `detected_bad_replica` 与 `repaired`。

### 验证（`tests/test_bonus_checksum_repair.py` + `tests/test_d15_recovery.py`）

- 双副本写入后手工把 DN1 chunk 改为同长度但不同内容（校验和损坏）；
  `repair_now` 返回 `detected=[{dn_id:dn1, reason:checksum_mismatch}]` 与
  `repaired=[{source:dn2, target:dn1}]`；DN1 重新 `verify_chunk` 为 ok、读取字节
  与原文件一致、副本表 `state=healthy`、修复历史含两类事件。
- 另覆盖读路径自愈、缺失副本重建、DN 重启上报校验和修复、MDS 崩溃重启后修复。

结果：**专项 1 项 + D15 4 项全部 PASS**。

---

## 3. 文件分块并行读写

### 实现

- `DFSClient` 新增 `parallel_workers`（默认 `PARALLEL_WORKERS=4`，
  `DFS_PARALLEL_WORKERS` / `--parallel-workers`）。
- 惰性创建 `ThreadPoolExecutor(max_workers=io_workers)`，`close()` 先
  `shutdown(wait=True, cancel_futures=True)` 再关闭 RPC 连接；
- `_dn()` 使用 `threading.local()` 为每个工作线程维护独立 `RPCClient`，避免共享
  单连接锁把并行请求串行化；
- **读**：chunk 列表按索引排序后通过 `_run_parallel(self._fetch_chunk, chunks)`
  并行获取并校验，结果按原顺序拼接；失败时取消/等待其余任务后抛出，不返回半数据；
- **写**：先生成全部 chunk 规格并登记到 `uploaded`（清理集合），chunk 上传函数
  `upload_one` 在独立线程执行主副本 `put_chunk`（含管道/降级 ack 校验）；
  等待 future 期间按 `lease_ttl/2` 续约，失败清理仍按原索引顺序组装 `new_chunks`；
- 操作日志 `write/read` 记录 `parallel_workers`，`read` 记录 `chunks` 数。

### 验证（`tests/test_bonus_parallel_io.py`）

1. `test_parallel_write_uploads_chunks_concurrently_and_correctly`：8 个 16 字节
   chunk，`parallel_workers=4`；在 `_dn` 前加 0.08s 延迟并用锁统计并发，断言
   最大并发 `>=2`、总耗时小于顺序下界（<0.55s，顺序约 0.64s+）；校验版本、chunk
   索引顺序、两个 DN 上每个 chunk 的字节与 checksum 一致、读回完整内容。
2. `test_parallel_read_fetches_chunks_concurrently_and_keeps_order`：8 chunk 文件，
   `parallel_workers=4`；给 `_fetch_chunk` 注入 0.08s 延迟，断言并发 `>=2`、耗时
   <0.55s、拼接内容与原始字节严格一致、日志 `parallel_workers=4, chunks=8`。

结果：**2 项全部 PASS**（正确性 + 并发证据 + 顺序保持）。

---

## 4. 简单权限位（owner/group/other + root 绕过）

### 实现

- `Inode` 新增 `owner`（默认 `root`）与 `group`（默认 `root`）；快照/WAL 兼容
  旧数据（缺失字段按 root），`stat/list` 返回 `owner/group/mode`；
- 权限语义模仿 POSIX 9 位权限：
  - 权限位 `mode` 低 9 位按 owner(6-8)/group(3-5)/other(0-2) 解析 `rwx`；
  - `user == "root"` 拥有全部绕过权限（保持既有测试与默认客户端行为不变）；
  - `user == inode.owner` 用 owner 位；`inode.group in groups` 用 group 位；否则用
    other 位；
- 身份参数：MDS RPC 的 `stat/list/mkdir/create/delete/open/commit_write/chmod`
  接受 `user`、`groups`；新文件/目录 owner=调用者，`group` 可由客户端 `group` 参数
  或 `groups[0]` 决定；
- 权限检查：
  - `open(r)` 需要 ancestors 目录 execute + 目标 read；`open(w)` 需要 ancestors
    execute + 目标 write；`commit_write` 再次校验目标 write（防止 open 后 chmod）；
  - `stat` 需要 ancestors execute + 目标 read；`list` 需要 ancestors execute +
    目录 read+execute；
  - `mkdir/create/delete` 需要父目录 write+execute（并沿祖先检查 execute）；
  - `chmod` 仅 owner 或 root 可执行，权限范围 `0..0o7777`，写 WAL 持久化；
- 新增 `PermissionDeniedError`（错误码类名）与 MDS RPC `chmod`；
- `DFSClient` 构造参数 `user/groups/group`；新增 `chmod(path, mode)` 方法；
  CLI 全局参数 `--user`、`--groups`、`--parallel-workers`、`--cache-capacity`，
  并为 `mkdir/touch` 增加 `--mode`，新增子命令 `chmod`。

### 验证（`tests/test_bonus_permissions.py`）

1. `test_owner_group_other_enforcement`：root 建 `/shared(0777)`，alice 建
   `/shared/perm(0755)` 与 `doc.txt(0640, group=dev)`：
   - alice 写/读成功，`stat` 返回 `owner=alice, group=dev, mode=0o640`；
   - bob（组 dev）读成功（group r），写被 `PermissionDeniedError` 拒绝且内容不变；
   - carol（非属主非组）读与 `stat` 均被拒绝且未产生缓存；
   - root 读/写绕过权限成功；失败操作日志记录 `ERROR:PermissionDeniedError`。
2. `test_directory_traverse_and_chmod_owner_rules`：alice 建 `/sandbox(0777)` 与
   `/sandbox/alice-only(0700)`、private.txt(0600)：bob 的 `ls/read/touch/rm` 全部
   因目录/文件权限被拒绝；alice `chmod` 目录 0755、文件 0644 后 bob 可读可列但
   写仍拒绝；bob `chmod` 被拒绝，alice 与 root `chmod` 成功并改变读写结果；
   alice 将目录改为 0555 后自己创建文件也被拒绝（父目录需 write+execute）。

结果：**2 项全部 PASS**（属主/属组/其他、目录遍历、写/删/列/stat/open、chmod
属主与 root 规则均验证）。

---

## 5. 加分项局限与说明

- LRU 仅约束进程内存中的条目数（容量默认 8），客户端重启后磁盘旧版本通过打开
  时版本校验与按需淘汰清理；未实现 LFU/权重/字节容量上限；
- 权限为课程级 UID/组名模型：无真实认证/密码、无 ACL/SUID/sticky，未对
  `update` 管理接口加权限；Web 控制台/默认客户端以 root 运行，CLI 可用
  `--user/--groups` 演示受限身份；
- 并行读写使用每客户端线程池（默认 4），受 MDS/DN 连接数与网络影响；chunk 数
  小于 2 或 `parallel_workers=1` 自动顺序执行；
- 校验和修复已由 D15 闭环实现并可独立验证，D19 不重复实现第二套机制。
