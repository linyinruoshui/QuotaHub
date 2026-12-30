# P3.1.1 常驻 API 与 MySQL 8.4 实测

在仓库根目录运行。准备 JDK 21、Maven 3.9、Python 3.10 以上和解压好的 MySQL 8.4 原生发行包。需要 `bin` 下的 `mysqld`、`mysql`、`mysqladmin`。用普通用户运行，保留 Python 断言，勿跳过 Maven 测试。Python 只使用标准库。下面的 PowerShell 命令使用仓库外的短路径，运行前将 MySQL 路径改为本机解压目录。

```powershell
$MySQL = (Resolve-Path '..\mysql-8.4.10-winx64').Path
$Out = [IO.Path]::GetFullPath((Join-Path $PWD '..\lab-01'))
mvn -B -ntp clean install
if ($LASTEXITCODE) { throw 'build' }
py -3 -B verification/p311/real/run.py --mysql-home $MySQL --out $Out
if ($LASTEXITCODE) { throw 'live checks' }
py -3 -B verification/p311/real/proof.py $Out
if ($LASTEXITCODE) { throw 'offline checks' }
```

输出目录必须尚不存在。需要约数 GB 空间。每次完整运行都会启动一台独立的回环 MySQL，要求 TLS，校验进程、数据目录和 UUID。每个场景单独建空库、受限账号、对象目录和临时身份。双进程场景共用同一组数据和凭证。驱动只操作自己创建的子进程，在停库恢复场景中会以同一数据目录重启本次实例。请勿作为系统服务运行。退出后保留本地数据目录、对象、类加载日志和全量证据，勿上传原始运行目录。

## 验证范围

- `smoke` 直接启动 API JAR，核验上传、幂等冲突、权限隔离、回放、报告和重评。
- `r1-*` 控制真实工作线程和出队时机。三个连续扩容窗口各跑三次，另测仅增上限、持续饱和和延期后定时唤醒。后两组预期按预算以 `OVERLOADED` 结束。
- `r2-*` 以数据库时钟决定放行时机。默认和双心跳各三次，另测短租约和无重试。要求原截止后五秒内写入 `FAILED / JOB_DEADLINE`，阻塞线程返回前后核对 SQL、HTTP 与对象摘要。
- `dual-*` 运行两个独立 JVM，检查并发幂等、已持久化分片的接管复用、迟到发布隔离和数据库中断恢复。
- `r3-*` 验证四种旧任务与后续同批重评的先后次序。`r4-*` 验证多组 FLUSH、接管退避、事务回滚及提交确认丢失。

默认运行 33 个场景。可以在新目录中追加参数 `--only r1-SELECTED-1 r2-default-1 dual-crash` 单独定位。子集不能代表完整结果。原有的 [行模型和批处理](../check.py) 与 [8 项 MySQL 契约](../mysql_check.py) 仍需分别执行。

## 复核

`inputs.json` 记录运行清单、JAR 与测试类摘要。`server/lifecycle.jsonl` 记录实例启停和版本。每个场景的 `identity.json`、`sql.jsonl`、`final.json` 和 `A/`、`B/` 下的进程记录、HTTP 响应、类来源及分段 journal 可用于交叉核验。同一 JVM 内使用单调时钟，跨 JVM 使用数据库时间、任务、代次和票据标识。测试控制只走测试类路径与子进程标准输入。

`proof.py` 重新读取原始记录和对象，检查各池及各批额度、进程与租约归属、票据顺序、唯一终态和发布指针。在线断言与离线复算均通过才会写入 `PASS`。未建立指定交错的样本记录为 `INVALID`，断言错误记录为 `FAIL`。任一非通过结果都会使运行退出码非零。请保留原目录排查原因，使用新目录复测。
