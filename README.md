# QuotaHub

QuotaHub 是一个用 Java 21 和 Spring Boot 实现的批处理调度后端。它用仿真数据比对作为工作负载，按批次轮转安排任务，分别限制 I/O、计算线程和已受理输入的字节数。

提交两份含有通道、帧号和数值的 CSV，系统会按键对齐数据，找出缺帧、多帧和超出容差的点。调度器把大任务拆成分片，记录每次提交、拒绝、重试和释放。常驻服务通过 MySQL 租约区分新旧执行者，旧线程即使晚返回，也必须通过版本校验才能发布结果。

当前版本为 **P3.1.1 验证版**。从 SimCompare P3.1 继承的包名、Maven 坐标和配置键保持兼容。已有的配额针对任务、线程和输入字节。GPU 设备管理尚未实现。

## 本地运行

准备 JDK 21 和 Maven 3.9，在仓库根目录执行下列命令。示例使用合成数据，批处理入口无需数据库。

```bash
mvn -B -ntp clean verify
java -jar compare-service/target/compare-service-3.0.0.jar --plan=kit/cases/positive.csv --out=out/demo --shard-keys=3
```

成功后先打开 `out/demo/status.csv` 查看四个试验的终态，再看 `counters.csv` 中的在途余额，以及 `results/` 下的比对结果。输出目录必须是新路径，重复使用同一路径会返回退出码 3。查看动态线程池调参示例可执行下列命令。

```bash
java -jar compare-service/target/compare-service-3.0.0.jar --tune-demo
```

## 从哪里看代码

| 想了解的问题 | 入口 |
|---|---|
| 一个大批次能否独占线程池 | [Lane](compare-service/src/main/java/dev/simcompare/service/Lane.java) 与 [Credits](compare-engine/src/main/java/dev/simcompare/service/Credits.java) |
| 连续扩容时，怎么避免无效重投 | [ManagedExecutor](pool-core/src/main/java/io/simcompare/pool/ManagedExecutor.java) 与 [Coordinator](compare-service/src/main/java/dev/simcompare/service/Coordinator.java) |
| 数据库已预留，提交资格却失效时怎么办 | [Resident](compare-api/src/main/java/dev/simcompare/service/Resident.java) 与 [Attempts](compare-persistence/src/main/java/dev/simcompare/persistence/Attempts.java) |
| 何时允许过期任务被接管 | [LeaseQueue](compare-persistence/src/main/java/dev/simcompare/persistence/LeaseQueue.java) 与 [Fenced](compare-persistence/src/main/java/dev/simcompare/persistence/Fenced.java) |
| 结果怎么算、如何处理缺帧 | [Aligner](compare-core/src/main/java/dev/simcompare/alignment/Aligner.java) 与 [Scorer](compare-core/src/main/java/dev/simcompare/scoring/Scorer.java) |

## 复核 P3.1.1

在 Maven 打包后用 Python 3.10 以上运行。Windows 可将 `python3` 换成 `py -3`。结果目录需为新目录。

```bash
python3 verification/p311/check.py out/check-01
```

批处理端使用实际 JVM、线程池和队列。常驻端使用实际调度和租约代码，测试进程通过 SQLite 串行执行简化后的 SQL。检测器会检查票据身份、计数、任务状态和日志顺序。耗时取决于机器负载，固定时限的故障注入要在空闲机器上运行。

真实数据库测试需要 Docker 和 Maven。下面的脚本为本次测试创建一次性 MySQL 8.4 容器、随机凭证和本地临时目录，退出后清理本次容器。首次使用会拉取镜像。它运行 8 项数据库契约测试。常驻 API 另有[基于原生 MySQL 8.4 的 33 个实测场景](verification/p311/real/README.md)，覆盖未插桩冒烟、扩容、总截止、双实例故障接管、同批公平性和多组 FLUSH。

```bash
python3 verification/p311/mysql_check.py
```

独立 Starter 消费者保留在主工程外，可以通过以下命令验证。

```bash
mvn -B -ntp clean install
mvn -B -ntp -f starter-consumer/pom.xml clean verify
```

[查看原始 P3.1.1 问题与模型验证记录](docs/P3.1.1.md)
