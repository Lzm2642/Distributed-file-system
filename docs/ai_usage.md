# AI 使用说明与反思（D20 提交版）

> 说明：本文件按课程 PDF 要求披露 AI 使用情况；请按本人实际使用过程核对/补充其他工具
> 与自行编写部分，确保真实。详细代码上下文见 `docs/report.md` 第 5、6 章。

## 1. AI 工具与使用范围

- 使用工具：**opencode**（命令行 AI 编程助手，当前会话模型 `deepseek-v4.1-flash`）；
  未使用第三方完整分布式协议库（raft/pbft/yjs 等），核心实现仅依赖 Python 标准库；
- 使用方式：AI 辅助设计讨论、代码骨架/样板生成、测试用例与文档草稿整理；
- 核心不变量与机制决策由本人确定并通过自动化测试/日志验证；
- 未让 AI 直接生成最终提交结论或替代运行验证（报告中数据/日志摘录均来自实际运行）。

| 模块 | AI 辅助内容 | 人工决策与验证 |
|---|---|---|
| RPC 框架 `src/rpc/` | 分帧、线程池服务端、重连、故障注入骨架 | 增加 `wire_code/details` 透传、停机钩子与活动连接关闭；RPC 17 项 + 重启测试 |
| 元数据 `src/mds/metadata.py`、`persistence.py` | inode 树、WAL/快照读写、回放流程草案 | 统一在线/回放 `_apply_record`、副本表由 inode 重建、权限位/owner/group、checkpoint 顺序；23 项元数据测试 |
| 复制管道/修复 `src/dn/`、`src/mds/repair.py` | 管道 ack、转发/回滚、验证与修复框架 | 两级 fsync 后才 ack、失败回滚、降级 pending、DN→DN 修复与历史证据；复制 9 项 + T4/T9 |
| 租约 `src/mds/leases.py` | 租约状态机、冲突/续约/释放代码 | 读共享写独占、`retry_after` 语义、清扫线程、`leases.json` 持久化；租约 6 项 + T2/T7 |
| 缓存 `src/client/cache.py` | 缓存目录与 lookup/store/invalidate 框架 | 版本/TTL/校验和/写时失效三重一致性、LRU 容量淘汰、命中率日志；缓存 8 项 + T5/T6 + LRU 2 项 |
| 心跳/故障 `src/mds/membership.py`、D15/D16 | 成员表、超时清扫、矩阵脚本骨架 | 1s×3 判死、实际 checksum 上报、`report_bad_replica`/scrub、固定种子矩阵；T3/T4/T8/T9 |
| 分块并行/权限（D19） | 线程池接入点、权限位与校验建议 | 每线程独立 RPC 连接、future 顺序/失败清理/续约、root 绕过与 owner/group/other 检查、`chmod`；并行 2 项 + 权限 2 项 |
| Web 控制台（可选） | HTTP 路由与单页 HTML/CSS/JS 框架 | 后端客户端池、API 契约、错误映射、DN 故障按钮安全边界、页面联调；Web 4 项 |

## 2. AI 曾出现的错误及修正（请结合本人真实过程补充）

1. **“同步写”只写主副本的伪同步风险**：早期思路若客户端分别调用两个 DN 的
   `put_chunk` 并在失败时忽略次副本，会造成元数据声称双副本但实际单副本。修正为
   主→从管道：主副本本地 fsync 后转发，下游 fsync+校验后回 ack，客户端校验整个
   副本链后才 `commit_write`，失败走回滚/显式降级 pending。
2. **随机端口心跳上报 port=0**：`build_server` 用端口 0 启动后闭包变量仍为 0，
   MDS 成员表拒绝注册；改为上报 `server.port` 实际端口。该问题由 T3/T4 心跳测试
   暴露。
3. **RPC 服务端停止后旧连接幽灵服务**：只关闭监听 socket 未关闭已接受连接，MDS
   重启后 DN 心跳仍走旧连接导致新 MDS 无法触发上报修复；修复为跟踪活动连接并在
   `stop()` 关闭，再执行停机钩子。
4. **缓存未命中原因笼统**：客户端重启后旧版本磁盘缓存存在但当前版本不存在时只记
   `cold`；补充旧版本扫描/清理并记录 `version_mismatch`，使 T5 证据准确。
5. **关闭顺序竞态**：最初先关 store 后停 RPC/后台线程，后台心跳/清扫可能访问已关
   闭 store；统一改为先 `server.stop()` 关闭 RPC、租约清扫、DN 监控/心跳，再
   checkpoint/关闭 store。
6. **测试等待竞态**：DN 重启上报修复用例中等到 `pending_repairs==0` 即检查文件，
   而初始 pending 为 0 时报告尚未完成会出现偶发失败；改为等待 `verify_chunk.ok`
   与 pending 为 0 同时成立。

## 3. 验证方法

- 全量自动化：`python -m unittest discover -s tests -t .`（当前 116 项，最终运行
  `OK`）；
- 固定种子故障矩阵：`scripts/run_matrix_t1_t9.ps1`（`RPC_FAULT_SEED=42`、
  `PYTHONHASHSEED=42`）全部 PASS；
- 真实多进程测试：`python scripts/multiprocess_test.py` 启动 MDS/DN1/DN2 与多个独立
  CLI 子进程，T1–T4 全部 PASS；
- 每项加分项独立测试：`tests/test_bonus_lru.py`、`test_bonus_parallel_io.py`、
  `test_bonus_permissions.py`、`test_bonus_checksum_repair.py`（共 7 项）；
- 手工/半自动演示：`scripts/kill_dn.ps1`、`docs/test_report.md` 第 6 节截图清单、
  `docs/demo_rehearsal.md` 彩排流程、Web 控制台操作。

## 4. AI 使用反思

- **帮助最大处**：快速搭建 RPC/测试夹具/前端/文档骨架，把时间留给一致性不变量、
  故障注入与验证；AI 对样板代码与测试矩阵整理效率很高。
- **最容易出错处**：分布式机制的边界条件不能只凭生成代码的“看起来合理”，例如
  同步副本 ack、租约过期与释放、缓存版本/失效路径、关闭竞态、端口/旧连接残留；
  必须用故障注入与日志反证，不能跳过测试。
- **改进建议**：先写清不变量和失败语义，再让 AI 辅助实现；每步小改并运行相关
  测试；保留失败与修正记录（本文件第 2 节）；对并发/持久化改动手工审查锁顺序、
  错误分支清理与资源关闭；最终报告中的现象必须来自实际运行日志。
