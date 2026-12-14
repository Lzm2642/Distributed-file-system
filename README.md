# 分布式文件系统（课程设计第六题）

Python 3.10+ 实现，自研轻量 RPC。当前进度：**D1 骨架 + D2–D3 元数据持久化 + D4 数据节点 chunk 存储**。

## 已完成

### D1：骨架与 RPC 框架

- 五进程拓扑骨架：元数据服务器 MDS、两个数据节点 DN、两个客户端服务；
- 长度前缀 + JSON 的 RPC 框架（线程池服务端、持久连接、超时、自动重连）；
- 确定性故障注入层（延迟 / 抖动 / 按方法丢包），用于后续故障恢复测试；
- 统一日志格式（控制台 + `logs/<component>.log`）；
- 一键启动 / 停止 / 测试脚本。

### D2–D3：元数据服务与持久化

- inode 命名空间树：路径归一化、父子索引、目录/文件创建、删除、属性查询、目录列举；
- WAL（`data/mds/wal.log`）：每次变更一条 JSON 记录，fsync 后才返回成功；
- 快照（`data/mds/snapshot.json`）：原子写入（临时文件 + `os.replace`），记录覆盖的 seq；
- 启动恢复：加载快照 → 回放 `seq > snapshot.seq` 的 WAL 记录 → 重新 checkpoint；
- 自动 checkpoint（每 100 次变更）与显式 `checkpoint` RPC，关闭时也会 checkpoint；
- WAL 尾部损坏检测与截断，保留损坏点之前的全部记录；
- 并发安全：命名空间操作由 `RLock` 串行化，支持多客户端并发访问；
- 预留 `update` 接口（size/version/chunks，version 单调不减），供 D8–D10 使用。

### D4：数据节点 chunk 存储

- 每个 chunk 保存为 `chunks/<chunk_id>.dat` + `chunks/<chunk_id>.meta.json`
  （含 size、SHA-256、created）；
- 两阶段写入：先写临时文件并 fsync，再原子 `os.replace`，最后写 sidecar；
- 读取时校验 SHA-256，内容被篡改会抛出 `ChecksumMismatchError`（D15 修复用）；
- `put_chunk` 支持客户端传入期望校验和，不匹配则拒绝写入且旧数据保持不变；
- 重启恢复：扫描 `chunks/` 重建索引；sidecar 缺失/不一致时按实际内容重建；
  清理残留临时文件与孤立 sidecar；
- chunk id 白名单（`[A-Za-z0-9][A-Za-z0-9._-]{0,127}`）防止路径穿越；
- chunk 上限默认 8MB（`DFS_MAX_CHUNK_BYTES` 可配），空 chunk 合法；
- `delete_chunk` 幂等，支持重试。

未实现（按计划在 D5、D8–D12 落地）：客户端文件操作、复制管道、
客户端缓存、租约锁、心跳与故障恢复。

## 目录结构

```
dfs/
├── src/
│   ├── common/          # 配置、异常、日志
│   ├── rpc/             # framing / fault / server / client
│   ├── mds/
│   │   ├── server.py    # MDS 入口，注册 RPC 方法
│   │   ├── metadata.py  # inode 树 + 命名空间操作（线程安全）
│   │   └── persistence.py  # WAL + 快照原语
│   ├── dn/
│   │   ├── server.py    # DN 入口，注册 chunk RPC 方法
│   │   └── storage.py   # chunk 落盘、校验和、重启恢复
│   └── client/cli.py    # 客户端 CLI + 客户端 RPC 服务
├── tests/
│   ├── test_rpc.py      # RPC 框架（17 项）
│   ├── test_metadata.py # 命名空间与持久化（21 项）
│   ├── test_mds_rpc.py  # MDS 端到端与重启恢复（5 项）
│   ├── test_dn_storage.py # chunk 存储（15 项）
│   └── test_dn_rpc.py   # DN 端到端与重启恢复（3 项）
├── scripts/             # start_all / stop_all / run_tests
├── docs/design.md       # 设计文档
└── README.md
```

## 环境

- Python 3.10 及以上（使用了 `X | None` 类型标注）；
- 无第三方依赖，仅标准库；
- Windows PowerShell 5.1 下验证。

> 注意：如果 `python` 指向 Microsoft Store 的占位程序，脚本会静默失败。
> 此时用 `-PythonExe` 传入真实解释器路径，例如：
> `scripts\start_all.ps1 -PythonExe "D:\miniconda3\python.exe"`。

## 进程与端口

| 进程 | 角色 | 端口 | 启动命令 |
|---|---|---|---|
| mds | 元数据服务器（元数据落盘） | 8000 | `python -m src.mds.server --port 8000` |
| dn1 | 数据节点 1（chunk 落盘） | 8001 | `python -m src.dn.server --dn-id dn1 --port 8001` |
| dn2 | 数据节点 2（chunk 落盘） | 8002 | `python -m src.dn.server --dn-id dn2 --port 8002` |
| client1 | 客户端服务（接收缓存失效） | 8011 | `python -m src.client.cli serve --name client1 --port 8011` |
| client2 | 客户端服务 | 8012 | `python -m src.client.cli serve --name client2 --port 8012` |

MDS 元数据默认存放于 `data/mds/`，DN chunk 默认存放于 `data/dn/<dn-id>/chunks/`；
可用 `--data-dir` 或 `DFS_MDS_DATA` / `DFS_DN_ROOT` 覆盖，
其余端口均可用环境变量覆盖（见 `src/common/config.py`）。

## MDS RPC 接口（D2–D3）

| 方法 | 参数 | 说明 |
|---|---|---|
| `ping` | - | 角色、pid、当前 seq、inode 数量 |
| `echo` | `text` | 连通性自检 |
| `mkdir` | `path, mode=0o755` | 创建目录（父目录必须存在） |
| `create` | `path, mode=0o644` | 创建空文件 |
| `delete` | `path` | 删除文件或空目录（不允许删除根） |
| `stat` | `path` | 返回 inode 属性（id/size/version/mtime/chunks…） |
| `list` | `path="/"` | 列出目录内容，按名称排序 |
| `update` | `inode_id, fields` | 修改文件属性（size/version/chunks/mtime/mode） |
| `checkpoint` | - | 立即写快照并清空 WAL，返回 seq/inode 数 |

路径规则：必须是绝对路径；`//a//b/` 归一化为 `/a/b`；拒绝 `..`；
文件名 UTF-8 编码不超过 255 字节。

## DN RPC 接口（D4）

chunk 数据以 **base64 字符串**传输（RPC 载荷是 JSON）。

| 方法 | 参数 | 返回 |
|---|---|---|
| `ping` | - | 角色、dn_id、pid、chunk 数量、总字节数 |
| `put_chunk` | `chunk_id, data(base64), checksum=None` | `{chunk_id,size,checksum,created}` |
| `get_chunk` | `chunk_id` | `{chunk_id,size,checksum,data(base64)}` |
| `delete_chunk` | `chunk_id` | `{chunk_id,deleted}`（幂等） |
| `stat_chunk` | `chunk_id` | chunk 元数据 |
| `list_chunks` | - | `{count,chunks:[...]}` |
| `inventory` | - | `{count,total_bytes,chunks_dir}` |

错误码（`RemoteError.code`）：`InvalidChunkIdError`、`ChunkNotFoundError`、
`ChecksumMismatchError`、`ChunkTooLargeError`、`InvalidChunkDataError`。

## 快速开始

```powershell
# 1. 启动 5 个进程（自动做健康检查）
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1

# 2. 手动健康检查
python -m src.client.cli ping all

# 3. 停止全部进程（MDS 会先 checkpoint）
powershell -ExecutionPolicy Bypass -File scripts\stop_all.ps1
```

## 运行测试

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1
# 等价于
python -m unittest discover -s tests -t . -v
```

当前共 **61 项测试**，覆盖：

- RPC：正常调用、kwargs/params、持久连接、512KB 大包、未知方法、远端异常、
  参数错误、超时重连、连接失败、8 线程并发、故障延迟、全量丢包、按方法丢包、
  故障配置可复现性；
- 元数据：根目录、创建/查询/列举、路径归一化、非法路径、重名、缺失父目录、
  非空目录删除、根删除保护、超长文件名、并发创建；
- 持久化：快照往返、纯 WAL 回放（崩溃模拟）、快照+WAL 组合、WAL 尾部损坏截断、
  inode id 续增、update 持久化、多次重启后 CRUD 结果一致；
- 端到端（MDS）：RPC 建目录/建文件/查询/删除、MDS 重启后元数据恢复（含不 checkpoint
  的崩溃场景）、错误码映射、多客户端共享命名空间；
- chunk 存储：二进制往返、空 chunk、覆盖写、期望校验和（接受/拒绝且旧数据保留）、
  幂等删除、缺失错误、列表与统计、非法 id、超限、重启恢复、sidecar 重建、
  残留临时文件/孤立 sidecar 清理、读取时损坏检测、并发读写；
- 端到端（DN）：base64 传输往返、list/inventory/ping、DN 重启后 chunk 恢复、
  错误码映射。

## 崩溃恢复验证（手动）

```powershell
# 1. 启动 MDS 并写入数据
python -m src.mds.server --port 8000
python -c "from src.rpc.client import RPCClient; c=RPCClient('demo','127.0.0.1',8000); c.call('mkdir', path='/demo'); c.call('create', path='/demo/a.txt'); c.close()"

# 2. 直接杀掉 MDS 进程（模拟崩溃，WAL 中已有记录）
# 3. 重新启动 MDS，然后查询
python -c "from src.rpc.client import RPCClient; c=RPCClient('demo','127.0.0.1',8000); print(c.call('stat', path='/demo/a.txt')); print(c.call('ping')); c.close()"
```

实测结果：重启后 `/demo/a.txt` 完整恢复，`seq=2`，随后 `checkpoint` 生成
`snapshot.json` 并把 `wal.log` 截断为 0 字节。

## 故障注入（实验用）

| 环境变量 | 含义 | 示例 |
|---|---|---|
| `RPC_FAULT_DELAY_MS` | 每个请求固定延迟 | `200` |
| `RPC_FAULT_JITTER_MS` | 随机附加延迟上限 | `100` |
| `RPC_FAULT_DROP_RATE` | 丢包概率 | `0.1` |
| `RPC_FAULT_DROP_METHODS` | 仅对指定方法丢包（逗号分隔） | `ping,echo` |
| `RPC_FAULT_SEED` | 固定随机种子，保证可复现 | `42` |

丢包模拟方式：服务端不返回响应并关闭连接，客户端表现为
`RPCConnectionError`，下一次调用自动重连。

## 下一步（D5）

1. Client CLI：`mkdir/touch/write/read/rm/stat/ls` 七个基本操作；
2. 端到端单副本联调：client → MDS（元数据）→ DN（chunk）；
3. 统一操作日志。
