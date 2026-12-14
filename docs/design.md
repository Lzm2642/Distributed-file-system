# 设计文档

> 状态：D1–D4 完成。D17–D18 在此基础上补充关键机制说明。

## 1. 系统架构

五进程拓扑（MDS + 2 DN + 2 Client），RPC 通信，元数据与数据分离。

```
client1/2 ──RPC──> MDS (8000)        命名空间、元数据、WAL/快照、租约、副本表
     └─────RPC──> dn1(8001)/dn2(8002) chunk 存储、校验和、复制管道
```

## 2. 进程与接口

### 2.1 RPC 框架（D1，已实现）

- 帧格式：4 字节大端长度 + UTF-8 JSON；
- 服务端：`ThreadingTCPServer`，每连接一个线程，支持持久连接；
- 客户端：单连接 + 锁，调用失败关闭连接并在下次调用时重连；
- 错误语义：网络层 `RPCConnectionError` / `RPCTimeoutError`，
  远端异常 `RemoteError(code, message, traceback)`；
- 故障注入：服务端处理请求前按 `FaultConfig` 注入延迟或丢包。

### 2.2 MDS 接口（D2–D3，已实现）

| 方法 | 参数 | 阶段 |
|---|---|---|
| `ping` / `echo` | - / `text` | D1 |
| `mkdir` / `create` / `delete` / `stat` / `list` | 路径等 | D2–D3 |
| `update` | `inode_id, fields` | D2–D3（D10 使用） |
| `checkpoint` | - | D2–D3 |
| `open` / `commit_write` / `renew_lease` / `release_lease` | - | D10–D11 |
| `register_client` / `heartbeat_dn` / `report_chunks` | - | D12 |

### 2.3 DN 接口（D4，已实现）

chunk 正文以 base64 字符串经 JSON RPC 传输。

| 方法 | 参数 | 说明 |
|---|---|---|
| `ping` | - | 角色、dn_id、pid、chunk 数、总字节数 |
| `put_chunk` | `chunk_id, data, checksum=None` | 写入并返回 `{chunk_id,size,checksum,created}` |
| `get_chunk` | `chunk_id` | 读取并校验，返回 `{...,data}` |
| `delete_chunk` | `chunk_id` | 幂等删除 |
| `stat_chunk` | `chunk_id` | 元数据 |
| `list_chunks` | - | 全部 chunk 元数据（按 id 排序） |
| `inventory` | - | 数量与总字节数 |

## 3. 元数据模型（D2–D3）

`Inode` 字段：

```
id, name, parent_id, kind(dir|file), mode,
size, version, mtime, ctime, chunks[]
```

- 根目录固定 `id=1`、`name=""`、`parent_id=0`；
- `parent_id -> {name: inode_id}` 子项索引常驻内存，启动时由 inode 列表重建；
- 文件 `chunks` 为 D8–D10 预留：`{index, chunk_id, size, checksum, replicas[]}`；
- `version` 在写入提交时单调递增（`update` 拒绝回退）。

路径规则：绝对路径；折叠重复斜杠与 `.`；拒绝 `..`；名称 ≤255 字节；
删除根目录与删除非空目录都显式报错。

## 4. 持久化与恢复

### 4.1 MDS WAL

- 每次变更生成一条记录：`{seq, ts, op, ...}`，`op ∈ {mkdir, create, delete, update}`；
- 追加写入 `wal.log` 并 `flush + fsync` 后才向客户端返回成功；
- 记录包含完整 inode 快照，回放不需要重新计算 id 或时间戳。

### 4.2 MDS 快照

- `snapshot.json` 保存 `{version, seq, next_inode_id, inodes[]}`；
- 写入方式：临时文件 + `os.replace`，避免半写快照；
- checkpoint 后清空 WAL，`seq` 作为“已覆盖位置”随快照保存。

### 4.3 MDS 启动恢复流程

```
load snapshot ──> 恢复 inode 树与 children 索引
      │
      ├── 无快照：初始化根目录
      ▼
replay wal.log 中 seq > snapshot.seq 的记录（按记录顺序）
      │  单条记录非法：记录错误日志并跳过
      │  尾部 JSON 损坏：截断到最后一个完整记录
      ▼
存在回放或首次启动 ──> 立即 checkpoint（写快照 + 清空 WAL）
```

崩溃语义：已返回成功的操作一定在 WAL 中，重启后可恢复；未返回的请求可能
丢失，符合“至少一次 + 幂等重试”的课程项目定位。

### 4.4 MDS 并发与一致性

- MDS 单点，所有命名空间操作由 `RLock` 串行化 → 元数据线性一致；
- 外部表现为“元数据强一致、数据 close-to-open 一致性”（数据部分 D10–D11 实现）；
- `checkpoint` 与变更操作互斥，快照总是某个完整状态。

### 4.5 DN chunk 存储（D4）

磁盘布局：

```
data/dn/<dn_id>/chunks/
    <chunk_id>.dat            # chunk 原始字节
    <chunk_id>.meta.json      # {"chunk_id", "size", "checksum", "created"}
```

写入流程（两阶段）：

1. 校验 chunk id 与大小上限（默认 8MB），计算 SHA-256；
2. 若客户端提供 `checksum` 且不一致 → `ChecksumMismatchError`，旧数据不动；
3. 写临时文件并 fsync，`os.replace` 原子替换 `<id>.dat`；
4. 原子写 `<id>.meta.json`，更新内存索引后返回。

读取流程：按索引定位文件 → 读出全部字节 → 重新计算 SHA-256 → 与 sidecar 中
记录的校验和不一致时抛 `ChecksumMismatchError`（D15 据此触发副本修复）；
不会自动改写已记录的校验和，避免把损坏“洗白”。

重启恢复（扫描 `chunks/` 目录）：

- 以 `.dat` 文件为准重建内存索引；
- sidecar 缺失、不可解析或 size 不一致：按文件实际内容重新计算校验和并重建 sidecar；
- sidecar 存在且 size 一致：信任 sidecar（内容校验发生在读取时）；
- 清理 `.tmp-*` 残留与没有对应 `.dat` 的孤立 sidecar；
- 未知文件名告警后忽略。

并发：所有操作用同一把 `RLock` 串行化，RPC 服务端线程可安全并发调用。

## 5. 故障注入与测试矩阵

已具备 `FaultConfig`（延迟/丢包/可复现种子），D13 在此之上实现 T1–T9。

当前自动化测试 **61 项**（RPC 17、元数据 21、MDS 端到端 5、chunk 存储 15、
DN 端到端 3），全部通过。崩溃恢复用 `simulate_crash()`（MDS）与直接重启
DN 进程（chunk）模拟“进程被 kill 且未做优雅关闭”。

## 6. 权衡与局限性

- MDS 单点故障（题目允许，与 GFS 一致）；D10 之后的元数据更新仍集中在该节点；
- MDS 每次变更 fsync，吞吐量低，以正确性优先；
- MDS 快照全量写入，命名空间很大时 checkpoint 开销线性增长；
- DN 尚不向 MDS 主动上报 chunk 清单（D12 `report_chunks` 实现）；
- DN 读取时整块读入内存，大 chunk 场景需分块流式化（本项目 chunk 上限 8MB）；
- 未实现目录 `rename`、硬链接、POSIX 权限语义；
- 单机多进程模拟，网络分区以进程级故障 + RPC 丢包模拟。
