# 课程设计 PDF 要求检查表（题目六 分布式文件系统）

> 对照文件：`2026年秋《分布式系统》课程设计作业描述.pdf`（2026-12-18 用本地 PyMuPDF 提取全文核对）。
> 结论：**课程 PDF 全部必做要求已满足；4 项加分项已实现并有独立验证；报告已按 PDF 8 章要求
> 完善为 `docs/report.md`（排版/截图/个人信息需本人最终确认）。**

## 1. 总体要求与 AI 规范

| PDF 要求 | 当前实现/材料 | 状态 |
|---|---|---|
| 单机多进程模拟分布式节点，节点间 RPC/消息通信 | `scripts/start_all.ps1` 启动 MDS + DN1 + DN2 + client1 + client2 五个独立 OS 进程；CLI 为独立客户端进程；全部节点通信走自研 TCP+JSON RPC；`scripts/multiprocess_test.py` 再以独立子进程实测 T1–T4 | 满足 |
| 不直接 pip/import 第三方完整分布式协议库 | 全项目仅 Python 标准库，无 requirements/第三方依赖；RPC、WAL、租约、复制、缓存、心跳、修复、权限均自行实现 | 满足 |
| 机制正确性/测试完整性/报告分析为主 | 116 项自动化测试、T1–T9 固定种子矩阵、真实多进程测试、故障注入脚本、日志与修复历史证据、报告逐段代码解释 | 满足 |
| 披露 AI 工具、使用模块、AI 生成/修改部分、AI 错误及修正、验证方法 | `docs/report.md` §5、`docs/ai_usage.md`：明确工具 opencode / deepseek-v4.1-flash（如另用其他工具请补充）、模块表、6 个实际错误修正案例、验证方法 | 满足（个人信息请核对） |
| AI 使用反思：帮助最大处、出错处、验证方法、改进建议 | `docs/report.md` §6、`docs/ai_usage.md` §4 | 满足（请结合个人体会核对） |
| 自行设计测试与故障场景（注入点、预期、不变量） | T1–T9 表（场景/注入方式/预期不变量/实际结果）；`kill_dn.ps1`、`RPC_FAULT_*`、人工篡改 chunk、MDS 崩溃模拟 | 满足 |
| 报告包含关键代码片段并逐段解释 | `docs/report.md` §3：WAL 回放/快照、复制管道/forward_put、租约状态机/commit_write、缓存 lookup/invalidate、恢复/并行/权限要点，每段均有逐段解释 | 满足 |
| 不抄袭/不伪造测试结果 | 自研实现；测试日志、修复历史与运行命令可复现；报告数字来自实际运行 | 满足 |

## 2. 题目（六）基本要求（13 条）

| # | PDF 要求 | 实现与验证 | 状态 |
|---|---|---|---|
| 1 | 编程语言不限，推荐 Python/Java | Python 3.10+（实测 3.13.12），仅标准库 | 满足 |
| 2 | ≥1 MDS、2 DN、2 客户端进程 | MDS 8000、DN1 8001、DN2 8002、client1 8011、client2 8012；`start_all.ps1` + `ping all`；CLI 进程可按需并发 | 满足 |
| 3 | 节点间采用 RPC | `src/rpc/` 自研长度前缀+JSON RPC；`tests/test_rpc.py` 17 项 | 满足 |
| 4 | 创建文件、删除文件、读取、写入、查看属性、创建目录、列出目录 | `touch`（创建空文件，已存在返回原文件）/`write`（不存在自动创建）、`rm`、`read`、`write`、`stat`、`mkdir`、`ls`；`tests/test_client_e2e.py` 9 项；CLI 与 Web 控制台 | 满足（报告已注明映射） |
| 5 | 元数据与文件数据分开管理 | MDS 仅 inode/命名空间/WAL；chunk 字节只存 DN `.dat`+sidecar；修复数据 DN→DN 不经过 MDS | 满足 |
| 6 | 文件数据至少 2 副本，正常情况下不同 DN | 默认 `DEFAULT_REPLICATION=2`，放置 `rotate(sorted(dn_ids),(inode+index)%n)[:2]`；管道 ack 校验；`tests/test_replication.py` 9 项 | 满足 |
| 7 | 明确说明一致性模型 | `docs/report.md` §1.4、`docs/design.md` §5：元数据强一致 + 数据 close-to-open + 读写租约/缓存一致性 | 满足 |
| 8 | 客户端本地缓存（内存或磁盘） | `src/client/cache.py` 内存 OrderedDict + 磁盘 `cache/<client>/v<ver>/inode-*.bin/.json`；缓存 8 项 + T5 + LRU 2 项 | 满足 |
| 9 | 缓存一致性机制（TTL/写时失效/版本号校验三选一） | 三种全部实现：MDS 写/删除推送 invalidate、每次 open 版本校验、TTL 兜底；T5/T6、Web 双客户端演示 | 满足 |
| 10 | 简单文件锁或租约处理多客户端同时访问 | per-file 读写租约（读共享/写独占）、续约/释放/过期清扫、`LEASE_BUSY+retry_after`、`leases.json` 恢复；T2/T7 + 租约 6 项 | 满足 |
| 11 | DN 或客户端重启后恢复已有文件和数据 | DN 重启扫描重建 + 上报清单 + 坏/缺失副本修复；客户端重启磁盘缓存复用 + 版本回源；MDS WAL/快照/leases.json；T4/T5/T8/T9 | 满足 |
| 12 | 提供本地多进程测试脚本，至少测试四场景 | `scripts/multiprocess_test.py` 启动独立 MDS/DN1/DN2/多个 CLI 子进程并实测：T1 两客户端同时读、T2 两客户端同时写、T3 杀 DN1 后仍可读、T4 DN1 重启后副本恢复，输出 `[SUCCESS] multiprocess test T1-T4 passed`；另有 `run_t1_t5.ps1`/`run_matrix_t1_t9.ps1` | 满足 |
| 13 | 输出关键操作日志和实验结果截图 | `logs/ops-*.log`（固定字段+detail）、`logs/mds.log`、`repair_history`、报告/测试报告日志摘录；截图已保存 `docs/screenshots/fig_4_1~fig_4_15` 并插入 `docs/分布式文件系统课程设计实验报告.docx` §4.1/§4.2/§4.5 | 满足 |

## 3. 题目（六）加分项（7 项，已实现 4 项）

| # | 加分项 | 实现 | 独立验证 | 状态 |
|---|---|---|---|---|
| 1 | LRU/LFU 等缓存替换 | LRU：`ClientCache` OrderedDict + `cache_capacity`（默认 8），淘汰清磁盘、`lru_evictions` | `tests/test_bonus_lru.py`（2 项）PASS | 实现并验证 |
| 2 | Raft/Paxos 元数据主节点选举 | 未实现（方案与报告已说明性价比不作为必做） | - | 未实现（如实披露） |
| 3 | 基于用户/用户组访问权限控制 | owner/group/other 9 位权限、root 绕过、`chmod`、文件/目录权限与遍历检查 | `tests/test_bonus_permissions.py`（2 项）PASS | 实现并验证 |
| 4 | 文件分块存储和并行读写 | chunk 切分 + 每客户端线程池（默认 4）+ 线程本地 DN RPC；并行上传/下载按序校验拼接 | `tests/test_bonus_parallel_io.py`（2 项）PASS | 实现并验证 |
| 5 | 数据校验和与损坏副本修复 | `verify_chunk` + 读路径 `report_bad_replica` + DN 重启上报校验实际 checksum + `repair_now/scrub` 从健康副本重建 + `repair_history` | `tests/test_bonus_checksum_repair.py`（1 项）+ D15（4 项）PASS | 实现并验证 |
| 6 | 副本动态迁移和负载均衡 | 未实现 | - | 未实现（如实披露） |
| 7 | 客户端离线编辑和冲突合并 | 未实现 | - | 未实现（如实披露） |

加分项已在 `docs/report.md` §7.2 与 `docs/bonus.md` 单独列出实现与验证结果，符合 PDF
“需在报告中单独列出并给出验证结果”的要求。

## 4. 作业提交与报告要求（PDF 第三部分）

| 要求 | 当前材料 | 状态 |
|---|---|---|
| zip 命名 `学号_姓名.zip`，含报告与代码 | `scripts/package.ps1 -StudentId 学号 -Name 姓名` 生成只含 `src/tests/scripts/docs/README.md` 的 zip（已实测生成、排除日志/数据/缓存/.git）；需本人传真实学号姓名执行 | 满足（待填真实学号姓名） |
| 报告正文 12–16 页（中难度，≤20 页） | `docs/report.md` 已按 8 章重组并压缩（852 行、约 4 万字符，含代码块与表格）；按学校模板（如 10.5/12pt、1.25–1.5 倍行距）排版即可控制 12–16 页；若超过 20 页可删减 §3 代码块注释性空行/§7.3 细节（不删逐段解释） | 满足（需本人排版确认页数） |
| 报告 1) 问题分析与设计思路 | `docs/report.md` §1：所选题目/难度、架构与进程端口、RPC 接口表、一致性模型与取舍 | 满足 |
| 报告 2) 实现细节（数据结构/状态机/持久化/恢复流程） | §2：Inode/chunks/副本表/缓存布局、WAL/快照/leases.json/DN 存储格式、租约状态机图、复制/降级/修复流程、缓存、心跳 | 满足 |
| 报告 3) 关键代码解释 | §3：WAL 回放/快照、复制管道、租约状态机、缓存校验/失效的代码片段 + 逐段解释；§3.5 补充恢复、并行、权限 | 满足 |
| 报告 4) 测试与运行情况 | §4：116 项/矩阵/多进程命令、T1–T9 用例/注入点/预期/实际、实际日志摘录、发现问题与修正 | 满足 |
| 报告 5) AI 使用说明 | §5 + `docs/ai_usage.md`：工具 opencode/deepseek-v4.1-flash、模块表、AI 错误与修正、验证方法 | 满足（请核对个人实际工具） |
| 报告 6) AI 使用反思 | §6 + `docs/ai_usage.md` §4：帮助最大处、易错点、验证方法、改进建议 | 满足（请结合个人体会） |
| 报告 7) 结果分析 | §7：功能覆盖表、加分项单独验证表、性能/开销观察、局限与未实现部分 | 满足 |
| 报告 8) 心得体会 | §8：对分布式机制理解、遇到的问题与解决方法 | 满足（请按个人语言润色） |
| 完整项目代码/配置/脚本/测试，目录按 src/tests/scripts/docs | 已按 `src/`、`tests/`、`scripts/`、`docs/` 组织；附 `README.md`/`.gitignore` | 满足 |
| README 环境依赖、启动、测试、进程角色与端口 | `README.md` 含环境、进程端口表、启动/演示/测试/打包命令、CLI 参数与限制 | 满足 |
| 一键启动/测试脚本或明确分步命令 | `scripts/start_all.ps1`、`stop_all.ps1`、`run_tests.ps1`、`run_t1_t5.ps1`、`run_matrix_t1_t9.ps1`、`demo_d5_d6.ps1`、`kill_dn.ps1`、`multiprocess_test.py`、`package.ps1` | 满足 |
| 关键模块有注释，但不替代报告解释 | 源码含模块/函数 docstring 与关键注释；报告另做逐段机制解释 | 满足 |
| 其他材料酌情提供 | Web 控制台 `src/web/`（可选）、演示彩排/最终总结/测试报告/AI 说明/加分项文档 | 满足 |
| 测试/故障场景可由 README 复现 | README 与 `docs/test_report.md` 给出完整命令；测试固定种子 42；多进程脚本独立可运行 | 满足 |

## 5. 提交前必须由本人完成的事项

1. 在 `docs/report.md` / `docs/ai_usage.md` 中核对 **AI 工具名**（当前写为 opencode /
   deepseek-v4.1-flash）与“AI 生成后人工修改”的表述，按真实情况补充其他工具/自行编写部分；
2. 按学校/学院 Word 模板排版 `docs/report.md` 并确认正文 **12–16 页、不超过 20 页**；
3. Word 版报告已生成：`docs/分布式文件系统课程设计实验报告.docx`（由
   `scripts/build_report_docx.py` 从 `docs/report.md` + `docs/screenshots/` 生成，9 张截图
   已插入 §4.1/§4.2）；请按学校模板确认正文 12–16 页、不超过 20 页；如重跑测试可替换截图后
   重新运行生成脚本；
4. 执行 `scripts/package.ps1 -StudentId "你的学号" -Name "你的姓名"` 生成最终
   `学号_姓名.zip`，解压确认其中含报告/代码/脚本且无运行期日志/缓存；
5. 如答辩需要，按 `docs/demo_rehearsal.md` 彩排一次（含 Web 控制台备选演示）。

## 6. 结论

对照 PDF 中“总体要求 + 题目六 13 条基本要求 + 报告 8 项内容 + 提交物要求”检查，**无未满足
的必做项**；加分项实现 4/7 并已在报告单独给出验证结果；未实现的 3 项（Raft/Paxos 选主、
副本动态迁移、离线编辑合并）已在报告与总结中如实说明。唯一待本人完成的是个人信息核对、
Word 排版页数确认、截图插入与最终 zip 命名打包。
