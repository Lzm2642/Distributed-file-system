# D1–D20 最终收尾总结

## 1. 完成情况

| 阶段 | 天 | 内容 | 状态 |
|---|---|---|---|
| 第一周 | D1–D7 | RPC 框架/故障注入、MDS inode 树 + WAL/快照、DN chunk 存储/校验和、客户端七操作、单副本联调与日志、设计文档 | 完成 |
| 第二周 | D8–D9 | 双副本写复制管道（主→从、两级 fsync/checksum/ack、回滚）、MDS 副本表 | 完成 |
| 第二周 | D10–D11 | 读写租约管理器（共享/独占、续约、清扫、`LEASE_BUSY+retry_after`）、客户端内存+磁盘缓存/版本校验/写时失效/TTL/命中率日志 | 完成 |
| 第二周 | D12 | DN 心跳（1s×3 判死）、读自动切副本、降级写 `pending_replicas`、成员/修复编排 | 完成 |
| 第二周 | D13 | T1–T5 显式测试脚本、`kill_dn.ps1`、一键 `run_t1_t5.ps1` | 完成 |
| 第二周 | D14 | 关闭顺序/缓存 reason 等缺陷修复、操作日志 detail 字段补齐、`test_d14_operation_logs.py` | 完成 |
| 第三周 | D15 | 恢复闭环：`verify_chunk`、`report_bad_replica`、`scrub` 巡检、DN 重启上报验证实际 checksum 并重建、MDS 重启 `leases.json` 恢复租约/副本表条目恢复、RPC 停止旧连接修复 | 完成 |
| 第三周 | D16 | T1–T9 固定种子矩阵脚本、`docs/test_report.md`、日志摘录与截图清单 | 完成 |
| 第三周 | D17–D18 | `docs/report.md` 实验报告核心章节：架构/设计/实现 + 租约、复制管道、缓存、WAL 回放代码逐段解释 | 完成 |
| 第三周 | D19 | 加分项：LRU 缓存替换、分块并行读写、owner/group/other 权限位与 chmod、校验和坏副本修复独立验证 | 完成 |
| 第三周 | D20 | README 汇总、打包脚本、AI 使用说明/反思、演示彩排清单、可选 Web 控制台、收尾总结 | 完成 |

## 2. 最终验证结果

- 全量自动化：**116 项测试全部通过**（`scripts/run_tests.ps1`）；
- 真实多进程测试：`python scripts/multiprocess_test.py` 独立 MDS/DN1/DN2/CLI 子进程 T1–T4 通过；
- 对照课程 PDF 要求检查表：`docs/compliance_checklist.md`（必做项全部满足，加分项 4/7 实现）；
- T1–T5 一键脚本：5 项通过；
- T1–T9 固定种子（`RPC_FAULT_SEED=42`/`PYTHONHASHSEED=42`）矩阵：13 个目标全部通过；
- D19 加分项独立测试：7 项通过（LRU 2、并行 I/O 2、权限 2、校验和修复 1）；
- 可选 Web 控制台：4 项 HTTP 测试通过，手动可在浏览器完成文件操作/缓存失效/杀重启 DN/巡检修复；
- 打包脚本：已实测生成 zip（`src/tests/scripts/docs/README.md`，排除运行期目录与缓存）。

## 3. 最终交付物

| 类别 | 文件/目录 |
|---|---|
| 源码 | `src/{common,rpc,mds,dn,client,web}/` |
| 自动化测试 | `tests/`（116 项，含 T1–T9、D14/D15、Web、D19 加分项） |
| 脚本 | `scripts/{start_all,stop_all,run_tests,demo_d5_d6,kill_dn,run_t1_t5,run_matrix_t1_t9,package}.ps1` + `scripts/multiprocess_test.py` |
| 说明文档 | `README.md`、`docs/design.md`、`docs/test_report.md`、`docs/report.md`、`docs/分布式文件系统课程设计实验报告.docx`、`docs/bonus.md`、`docs/ai_usage.md`、`docs/demo_rehearsal.md`、`docs/compliance_checklist.md`、本文件 |
| 报告插图 | `docs/screenshots/`（图4-1～图4-15，已插入 Word 报告对应章节） |
| 演示 | `scripts/start_all.ps1` + CLI / `demo_d5_d6.ps1` / `python -m src.web.server` + `docs/demo_rehearsal.md` |
| 提交压缩包 | 运行 `scripts/package.ps1 -StudentId 学号 -Name 姓名` 生成 `学号_姓名.zip` |

## 4. 提交前最后检查清单

1. Word 报告已生成：`docs/分布式文件系统课程设计实验报告.docx`（由 `scripts/build_report_docx.py`
   从 `docs/report.md` + `docs/screenshots/` 生成，图4-1～图4-9 已插入 §4.1/§4.2）；
   请按学校模板调整封面/页数（目标 12–16 页、不超过 20 页），并核对 `docs/ai_usage.md`
   与报告第 5、6 章的真实 AI 使用情况；
2. 运行一次 `scripts/run_tests.ps1` 截图 `Ran 116 tests ... OK`，必要时再截
   `scripts/run_matrix_t1_t9.ps1` 的 `T1-T9 MATRIX: ALL PASSED (seed=42)`；
3. 按 `docs/demo_rehearsal.md` 走一遍 5–8 分钟演示，确认 `kill_dn`/重启 DN/修复日志、
   Web 控制台页面正常；
4. 执行打包命令并确认输出 `学号_姓名.zip`（默认生成在项目根目录，只含提交交付物）：
   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts\package.ps1 -StudentId "你的学号" -Name "你的姓名"
   ```
5. 如需更新 GitHub（如尚未 push）：
   ```powershell
   git add -A; git commit -m "Complete D19-D20: bonus features, packaging and summary"; git push origin main
   ```

## 5. 残余局限（报告已说明）

- MDS 单点；租约/失效端点/DN 成员表在内存（租约另有 `leases.json` 恢复，成员/端点靠重启后
  心跳与客户端操作重新注册）；
- 坏副本修复无周期性后台全量巡检，通过读上报/重启上报/`repair_now` 触发；全副本损坏时
  无健康源可重建；
- LRU 按条目数（默认 8），无 LFU/字节容量；权限为课程级 UID/组名 9 位模型，无真实认证/ACL；
- 并行 I/O 默认 4 线程，受连接/网络影响；单机多进程模拟，故障注入为进程级 + RPC 丢包。
