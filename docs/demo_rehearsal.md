# 演示彩排清单（D20）

目标：在 5–8 分钟内完整展示“五进程 + 基本操作 + 双副本/租约/缓存 + 故障检测 + 坏副本
修复 + 日志证据”，并准备可截图输出与离线兜底材料。

## 0. 彩排前准备（约 2 分钟）

```powershell
# 如已有旧进程先停掉
powershell -ExecutionPolicy Bypass -File scripts\stop_all.ps1

# 全量测试（可提前运行并截图，演示时不必现场等 2 分钟）
powershell -ExecutionPolicy Bypass -File scripts\run_tests.ps1
# 记录末尾：Ran 116 tests ... OK

# T1-T9 全矩阵（可提前跑；固定 seed=42）
powershell -ExecutionPolicy Bypass -File scripts\run_matrix_t1_t9.ps1
# 记录末行：T1-T9 MATRIX: ALL PASSED (seed=42)

# 真实多进程测试（独立 MDS + 2 DN + 多个 CLI 子进程；约 15 秒，可提前截图）
python scripts\multiprocess_test.py

# 如要现场展示加分项建议直接跑专项测试：
python -m unittest -v tests.test_bonus_lru tests.test_bonus_parallel_io tests.test_bonus_permissions tests.test_bonus_checksum_repair

# 若是干净环境，可先删除 cache/ 下旧演示缓存（不要删 data，除非想重置集群）
```

准备截图：全量测试通过页、矩阵通过页、`docs/test_report.md`、`docs/report.md`、
`docs/bonus.md`。

## 1. 启动集群与健康检查（30 秒）

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1
python -m src.client.cli ping all
```

口述：5 个进程为 MDS(8000)、DN1(8001)、DN2(8002)、client1(8011)、client2(8012)；
DN 每 1s 心跳，3 次超时判死。

## 2. 基本七操作 + 双副本 + 日志（60 秒）

```powershell
python -m src.client.cli mkdir /demo --name client1
python -m src.client.cli write /demo/hello.txt --text "hello distributed file system" --name client1
python -m src.client.cli read /demo/hello.txt --name client1
python -m src.client.cli stat /demo/hello.txt --name client1
python -m src.client.cli ls /demo --name client1
```

讲解 `stat` 输出：每个 chunk 的 `replicas` 长度 2、主副本/校验和；展示
`logs/ops-client1.log` 中 write/read 的 `inode/lease_id/notified/cache` 字段。

## 3. Web 控制台（60 秒，可选亮点）

```powershell
python -m src.web.server --port 8080
# 浏览器打开 http://127.0.0.1:8080
```

演示要点：
- 状态面板：MDS/DN1/DN2 alive、心跳 misses、待修复数、租约数；
- 文件操作：输入 `/demo/web.txt`、写入/读取/stat/ls；
- 缓存演示：客户端身份分别用 `web1`（连续 read 两次看 miss→hit）与 `web2`（写同一文件后 web1 再读看失效后拿到新版本）；
- 加分项：可在终端展示 `test_bonus_*` 通过结果（或 Web 页面观察并行/权限不体现，可由测试输出截图代替）。

## 4. 故障注入：杀 DN1 → 心跳判死 → 读切换（45 秒）

先在 `stat` 输出里记下某文件的 `chunk_id`，然后：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\kill_dn.ps1 -Name dn1
# 等约 3 秒
python -c "from src.rpc.client import RPCClient; import json; c=RPCClient('demo','127.0.0.1',8000); print(json.dumps(c.call('dn_status'), ensure_ascii=False, indent=2)); c.close()"
```

预期：`dn1.status=dead, misses=3, dn2.status=alive`；再用新客户端名/缓存读文件：

```powershell
python -m src.client.cli read /demo/hello.txt --name failover-reader --cache-dir cache\failover-reader
```

成功返回内容 = 读自动从 DN1 切到 DN2。

## 5. 坏副本篡改 → 重启 DN1 上报 → 自动修复（60 秒）

DN1 已停时篡改其 chunk 文件（用刚才记下的 `<CHUNK_ID>`；写成相同长度不同字节可
验证 `checksum_mismatch`，写短内容则为 `size_mismatch`）：

```powershell
$chunk = "<CHUNK_ID>"
[System.IO.File]::WriteAllText("data\dn\dn1\chunks\$chunk.dat", "corrupted-by-demo")
```

新开终端前台重启 DN1：

```powershell
python -m src.dn.server --dn-id dn1 --host 127.0.0.1 --port 8001 --mds-host 127.0.0.1 --mds-port 8000
```

等 2 秒查：

```powershell
python -c "from src.rpc.client import RPCClient; import json; c=RPCClient('demo','127.0.0.1',8000); print(json.dumps(c.call('pending_repairs'), ensure_ascii=False, indent=2)); print(json.dumps(c.call('repair_history', limit=10), ensure_ascii=False, indent=2)); c.close()"
Select-String -Path logs\mds.log -Pattern "detected bad replica|repaired chunk" | Select-Object -Last 10
```

预期：`repair_history` 含 `detected_bad_replica`（dn1，reason=size_mismatch 或
checksum_mismatch）与 `repaired`（source=dn2，target=dn1）；`pending_repairs`
归零。也可用 Web 控制台点“重启 DN”/“触发巡检修复”观察。

## 6. 加分项与收尾（60 秒）

- 展示加分项测试输出（LRU 2、并行 2、权限 2、校验和修复 1；合计 7 项全 PASS）；
- 展示 `docs/bonus.md` 表格或 `docs/test_report.md` 第 3 节矩阵；
- 停止：手动重启的 DN1 终端 `Ctrl+C`，再执行：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\stop_all.ps1
```

## 7. 常见故障排查

| 现象 | 处理 |
|---|---|
| `ping` 失败或端口占用 | 先 `ps scripts\stop_all.ps1`；确认无遗留 python 进程；必要时换端口 |
| `python` 是应用商店占位 | 给脚本传 `-PythonExe "D:\miniconda3\python.exe"` |
| 杀 DN 后立即查状态仍 alive | 等满 3 秒（3×心跳周期）或轮询 `dn_status` |
| 重启 DN1 失败 | 旧进程未退出/端口被占；用新终端前台启动并检查报错 |
| 缓存演示无 hit | 用新 `--cache-dir`/`--name` 或先清理 `cache\<name>`；连续两次读同一客户端名 |
| 演示路径已存在 | 用新文件名或先 `rm`；或重启前清理旧 `data/`（会清空集群数据） |

## 8. 离线兜底

若现场网络/环境异常，可直接展示预先保存的：`docs/test_report.md`、全量测试
末尾输出截图、T1–T9 矩阵通过截图、`repair_history` 输出截图和 Web 控制台截图。
