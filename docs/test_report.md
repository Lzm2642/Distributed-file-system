# 分布式文件系统测试报告（D16 汇总）

## 1. 测试环境

- 时间：2026-12-18；系统：Windows 10/11 + PowerShell 5.1；
- 解释器：Python 3.13.12（仅标准库，无第三方依赖）；
- 拓扑：进程内测试夹具启动 MDS + DN1 + DN2 + 客户端（部分用真实 5 进程脚本补充）；
- 故障测试心跳配置：`interval=0.15s`、`miss_limit=3`（判定死亡阈值 0.45s）；
- 固定随机种子：`RPC_FAULT_SEED=42`、`PYTHONHASHSEED=42`
  （`scripts/run_matrix_t1_t9.ps1` 自动设置；所有测试不依赖随机数据）。

## 2. 总体结果

| 项目 | 命令 | 结果 |
|---|---|---|
| 全量自动化测试 | `powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1` | **116 项全部通过（OK）** |
| 故障测试 T1–T5 | `powershell -ExecutionPolicy Bypass -File scripts\run_t1_t5.ps1` | **5 项全部通过** |
| 全量矩阵 T1–T9 | `powershell -ExecutionPolicy Bypass -File scripts\run_matrix_t1_t9.ps1` | **13 个目标全部通过，seed=42** |
| 真实多进程测试 T1–T4 | `python scripts\multiprocess_test.py` | **独立 MDS+2DN+CLI 子进程 T1–T4 全部 PASS** |
| D19 加分项独立测试 | `python -m unittest -v tests.test_bonus_lru tests.test_bonus_parallel_io tests.test_bonus_permissions tests.test_bonus_checksum_repair` | **7 项全部通过** |
| 等价 unittest 命令 | `python -m unittest discover -s tests -t . -v` | **Ran 116 tests ... OK** |

## 3. 测试矩阵 T1–T9

| 编号 | 场景 | 故障注入方式 | 验证不变量 | 自动化测试位置 | 结果 |
|---|---|---|---|---|---|
| T1 | 两客户端并发读同一文件 | 无（两线程 Barrier 同步） | 均成功、内容一致、读租约共享、结束时无残留租约 | `tests/test_t1_concurrent_read.py` | PASS |
| T2 | 两客户端并发写同一文件 | 无（两线程 Barrier 同步） | 写租约串行、version 单调为 1/2、无半写、旧 chunk 全部回收 | `tests/test_t2_concurrent_write.py` | PASS |
| T3 | 单 DN 宕机后读 | 停止 DN1 进程，等待心跳 3 次超时 | DN1 标记 dead（`misses=3`），读自动切 DN2 成功 | `tests/test_t3_dn_failover_read.py` | PASS |
| T4 | DN 重启后副本恢复 | 停止 DN1 → 降级写登记 pending → 重启 DN1 上报清单 | 上报后自动从 DN2 补齐副本，副本表恢复 healthy | `tests/test_t4_dn_restart_repair.py` | PASS |
| T5 | 客户端重启缓存恢复 | 写新版本使旧磁盘缓存过期 | 未变版本磁盘命中；新版本打开校验 `version_mismatch` 回源 DN | `tests/test_t5_client_restart_cache.py` | PASS |
| T6 | 缓存写时失效 | 客户端 B 写 A 已缓存文件 | MDS 推送 `invalidate`，A 内存与磁盘缓存清除，再读拿到新版本 | `tests/test_cache.py::test_write_push_invalidation_evicts_reader_memory_and_disk` | PASS |
| T7 | 租约超时释放 | 客户端持写租约不续约，等待 TTL 到期 | 期间他人 `LEASE_BUSY + retry_after`；到期被清扫，他人可获租约；旧租约续约失败 | `tests/test_leases.py::test_renew_extends_deadline_and_expiry_frees_the_file` | PASS |
| T8 | MDS 重启元数据/状态恢复 | 停止 MDS（WAL-only 崩溃/正常重启） | WAL 回放后元数据完整；`leases.json` 恢复未过期租约；待修复副本表条目恢复并可继续修复 | `tests/test_mds_rpc.py` 崩溃恢复 + `tests/test_d15_recovery.py` MDS 重启测试 | PASS |
| T9 | 坏副本检测与修复 | 手工篡改 DN chunk 文件 / 删除副本文件 / 重启前篡改 | 读路径或 `scrub`/重启上报发现 `checksum_mismatch`/`missing`，从健康副本重建，日志与 `repair_history` 记录证据 | `tests/test_d15_recovery.py` 三个恢复用例 | PASS |

### 3.1 全量测试分类统计（116 项）

| 模块 | 数量 | 说明 |
|---|---:|---|
| RPC 框架 | 17 | 正常调用、大包、超时重连、远端异常、并发、故障注入 |
| 元数据存储 | 23 | 命名空间、WAL/快照、副本表、并发 |
| MDS RPC | 5 | RPC 操作、重启恢复（含崩溃）、错误映射、并发 |
| DN chunk 存储 | 15 | 落盘/校验和/恢复/损坏检测/并发 |
| DN RPC | 3 | base64 往返、重启恢复、错误映射 |
| 客户端端到端 | 9 | 七种操作、CLI、日志、跨客户端、集群重启 |
| 复制管道与副本表 | 9 | 双副本管道、两级 fsync、回滚/降级、副本表对账 |
| 租约 | 6 | 共享/独占、冲突、续约/过期、属主校验、并发写 |
| 客户端缓存 | 8 | 内存/磁盘命中、推送失效、版本校验、TTL、损坏缓存 |
| 故障容错 T1–T5 | 5 | 显式矩阵脚本 |
| D14 日志字段 | 1 | 全操作 detail 字段与取值 |
| D15 恢复闭环 | 4 | 坏副本/缺失副本修复、DN 重启上报、MDS 重启租约与待修复表恢复 |
| Web 控制台（可选） | 4 | 页面/状态/日志校验、文件操作与缓存命中日志、浏览器双客户端失效推送、repair_now 与故障 API 校验 |
| D19 加分项 | 7 | LRU 2、分块并行读写 2、owner/group/other 权限+chmod 2、校验和坏副本独立重建 1 |

## 4. 运行命令与复现方式

```powershell
# 全量测试（可截图末尾 Ran 116 tests ... OK）
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1

# T1-T5 一键脚本
powershell -ExecutionPolicy Bypass -File scripts\run_t1_t5.ps1

# T1-T9 全矩阵（固定 RPC_FAULT_SEED=42 / PYTHONHASHSEED=42）
powershell -ExecutionPolicy Bypass -File scripts\run_matrix_t1_t9.ps1

# 真实多进程测试（独立 MDS/DN1/DN2 与 CLI 子进程）
python scripts\multiprocess_test.py

# D19 加分项专项测试（7 项）
python -m unittest -v tests.test_bonus_lru tests.test_bonus_parallel_io tests.test_bonus_permissions tests.test_bonus_checksum_repair
```

对单个脚本可直接运行，例如：

```powershell
python -m unittest -v tests.test_t1_concurrent_read
python -m unittest -v tests.test_t3_dn_failover_read
python -m unittest -v tests.test_d15_recovery
```

## 5. 关键日志摘录

### 5.1 心跳判定与复活（T3/T4）

```text
WARNING mds.dns: DN dn1 marked DEAD after 3 missed heartbeat(s) (0.466s since last heartbeat, threshold=0.450s)
WARNING mds.dns: DN dn1 rejoined after being marked dead
INFO mds.dns: DN dn1 reported 1 chunk(s)
```

### 5.2 坏副本检测与修复（T9，`mds.repair` logger）

```text
WARNING mds.repair: detected bad replica chunk=c2-v1-i0 dn=dn1 reason=checksum_mismatch source=read_path expected=<sha256> actual=<sha256> remaining_replicas=['dn2'] pending=['dn1']
INFO mds.repair: repaired chunk c2-v1-i0: dn2 -> dn1 (<sha256>)
INFO mds.repair: repair reconcile finished: repaired=1 failed=0 pending=0
```

`scrub`（`repair_now`）对缺失/校验和损坏副本的输出格式相同，`source=scrub`；
`reason` 取值为 `missing`、`size_mismatch` 或 `checksum_mismatch`。
`repair_history` RPC 返回结构化证据：`detected_bad_replica` 事件（chunk_id、dn_id、
reason、source、expected、actual）与 `repaired` 事件（chunk_id、source、target、
checksum）。

### 5.3 操作日志字段示例（`logs/ops-<name>.log`）

```json
{"ts":"2026-12-18T15:00:00.123","pid":1234,"op":"write","file":"/t9.bin","ver":1,"result":"OK","detail":{"inode":2,"lease_id":"La1b2c3d4e5f","bytes":29,"chunks":1,"replicas":2,"notified":1,"invalidation_failed":0,"degraded":false,"pending_repairs":0}}
{"ts":"2026-12-18T15:00:00.200","pid":1234,"op":"read","file":"/t9.bin","ver":1,"result":"OK","detail":{"inode":2,"bytes":29,"chunks":1,"cache":"miss","cache_source":"dn","cache_reason":"cold","cache_hits":0,"cache_misses":1,"cache_hit_rate":0.0,"cache_memory_hits":0,"cache_disk_hits":0,"cache_stores":1}}
```

### 5.4 手动故障注入日志（运行中集群）

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1
powershell -ExecutionPolicy Bypass -File scripts\kill_dn.ps1 -Name dn1
# 等待 3s 后查看 dn_status: dn1 dead / misses=3；读取已有文件由 dn2 成功返回
# 重启 DN1 后查看 pending_repairs / repair_history / mds.log 的 "repaired chunk"
```

## 6. 报告截图清单（建议）

1. `scripts\run_tests.ps1` 末尾：`Ran 116 tests ... OK`；
2. `scripts\run_matrix_t1_t9.ps1` 末尾：`T1-T9 MATRIX: ALL PASSED (seed=42)`；
3. `kill_dn.ps1` 输出 + `dn_status` 中 DN1 由 `alive` 变为 `dead`（`misses=3`）；
4. 重启 DN1 后 `pending_repairs` 归零、`repair_history` 中 `detected_bad_replica`
   与 `repaired` 事件（或 `mds.log` 中对应 WARNING/INFO 行）；
5. T9 篡改前后 `verify_chunk`/`get_chunk` 结果与客户端读取成功日志。

## 7. 已知限制与未覆盖项

- `scrub` 由 DN 重启上报、读路径坏副本上报或 `repair_now` 手动触发，尚无周期性
  后台全量巡检；
- 若某 chunk 的全部副本同时丢失/损坏，则无健康源可重建，只能保留 degraded/
  pending 状态等待人工恢复；
- MDS 重启后客户端失效端点与 DN 成员表为内存态，依赖客户端重新注册与 DN 心跳
  重新上报；租约状态通过 `data/mds/leases.json` 原子持久化恢复；
- 加分项（LRU/LFU、分块并行、权限、动态迁移等）未实现，属 D19 可选内容。
