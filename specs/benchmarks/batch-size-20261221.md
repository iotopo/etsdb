# 批次大小与写入性能（2026-12-21）

本报告通过公开 Go API，比较 1、10、100、500、1,000、5,000 点/批，以及 1 / 64 个设备序列。每组运行 10 次，采用每次至少 3 秒的 Go benchmark 自适应计时。结果描述单前台写入者的调用成本，后台 ETSDB 压缩关闭，不代表 HTTP 或长期持续写入容量。

## 环境与方法

- 生产代码：`6a28a0e6e1f5a94b7c6f9d307aafc37f4c05e537`，加上本报告随附的 [benchmark](../../readme_benchmark_test.go)；没有修改生产实现。
- Intel Core Ultra 9 285H，16 逻辑 CPU，63.5 GiB 系统可见内存；Windows 11 / amd64，Go 1.26.0，Badger v4.9.6。
- SAMSUNG MZVLC2T0HBLD-00BLL NVMe SSD；临时 Store 位于 C: NTFS 卷。
- 同步写开启，后台 ETSDB 压缩和监控关闭；Badger LSM 合并及其余存储配置保持默认。
- 每组使用新 Store、一个用户数据库、一个表；毫秒精度、UTC、无保留期到期、一小时压缩窗口。
- 每点两个字段（float temperature、int64 counter）；设备标签在固定的 1 或 64 个序列间轮转，时间戳与序列组合唯一。1 点/次调用 `Write`，其他调用 `WriteBatch`，与上一轮 README 基准一致。
- 时间戳、设备标签和 counter 更新计入时间；temperature 在批次初始化时准备并按槽位复用。初始化、关闭、写后查询点数校验不计时。每次运行结束核对全部点数，避免将覆盖写当成追加写。
- Go 自动调整迭代数，各场景累计写入点数不同；未固定同一数据量，也未测最终压缩成本。测试按批次大小递增、每个大小先 1 序列后 64 序列执行，未随机交错，系统负载和时间顺序可能影响结果。

## 复现

在仓库根目录运行（Go 1.26+、Python 3）：

```sh
python scripts/benchmark_report.py --packages . --bench '^BenchmarkBatchSizeWrite$' --benchtime 3s --count 10
```

每批耗时取每轮 `ns/op`，吞吐取 `samples/s`，每点分配字节数为 `B/op / 批次点数`。表中使用十轮中位数及实测最小–最大范围，范围不是置信区间。`B/op` 为累计堆分配，包含前台调用及计时期间的后台分配，不代表存活堆或 RSS 峰值。每批耗时为每轮调用平均值，不是单次调用 P95/P99。

## 结果

### 1 个序列

| 点/批 | 吞吐中位数（点/秒） | 吞吐实测范围 | 每批平均耗时中位数（ms） | 累计分配 B/点 | 分配次数/点 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 32,338 | 24,233–35,681 | 0.031 | 25836.5 | 340.00 |
| 10 | 169,005 | 161,142–191,092 | 0.059 | 6033.8 | 58.20 |
| 100 | 324,970 | 268,316–451,405 | 0.308 | 3712.9 | 23.32 |
| 500 | 600,710 | 592,462–606,517 | 0.832 | 3446.3 | 19.95 |
| 1,000 | 389,959 | 348,385–606,037 | 2.564 | 3371.2 | 19.49 |
| 5,000 | 360,840 | 300,379–527,493 | 13.865 | 2729.7 | 19.19 |

### 64 个序列

| 点/批 | 吞吐中位数（点/秒） | 吞吐实测范围 | 每批平均耗时中位数（ms） | 累计分配 B/点 | 分配次数/点 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 22,137 | 20,956–26,165 | 0.045 | 27209.5 | 357.00 |
| 10 | 31,415 | 26,975–36,199 | 0.319 | 22585.7 | 253.35 |
| 100 | 86,270 | 65,321–88,021 | 1.159 | 15697.1 | 162.65 |
| 500 | 266,649 | 264,336–273,881 | 1.875 | 5745.1 | 52.51 |
| 1,000 | 203,516 | 165,525–245,665 | 4.933 | 4552.8 | 36.86 |
| 5,000 | 316,943 | 266,133–340,066 | 15.776 | 3973.0 | 23.05 |

## 观察与使用建议

- 单序列从 1 增至 100、500 点/批，吞吐中位数分别约 32,338 → 324,970 → 600,710 点/秒；500 点/批约为 100 点/批的 1.85 倍。
- 64 序列从 100 增至 500、5,000 点/批，吞吐中位数约 86,270 → 266,649 → 316,943 点/秒。对应每批平均耗时中位数约 1.159 → 1.875 → 15.776 ms；5,000 点/批相对 500 点/批仅多约 19% 吞吐，但批次耗时约为 8.4 倍。
- 吞吐并不随批次严格递增：1,000 点/批在两类负载下的中位数均低于 500 点/批，单序列 5,000 点/批也低于 500 点/批。该轮没有进行阶段剖析或随机交错复测，不能确认回退来自何种因素，也不能将 500 点/批宣布为普适最优值。
- 每点累计分配随批次增加下降，但每批分配仍会显著增加。例如 64 序列下，500 和 5,000 点/批分别约 2.74 和 18.94 MiB/批。这不是峰值内存测量。
- 这些数据支持“批量能摊薄固定成本”，但不支持“批次越大必然越快”。可在目标机器上以 500 点/批作为候选，结合最大等待时间触发提交，再测 100–1,000 点/批范围；是否增至 5,000 点取决于业务延迟和内存预算。
- 本轮所有提交及写后点数校验通过。5,000 点成功仅适用于本负载的两字段、最多 64 序列；不是批次容量承诺。事务超限仍按公开 API 的原子失败语义处理。
- 本次 100 点/批结果与较早 README 测量不同，说明重复轮次之外还存在时段/系统状态差异。README 原有测量保留其原始日期与数据，本报告仅在本轮内作相对比较。

## 全部逐次结果

运行日期为 2026-12-21（UTC+08:00），计时进程总耗时 725.710 秒。下列为全部 120 条结果，包含迭代数、每批耗时及分配指标；点/批和序列数由名称给出。

```text
goos: windows
goarch: amd64
pkg: github.com/iotopo/etsdb
cpu: Intel(R) Core(TM) Ultra 9 285H
BenchmarkBatchSizeWrite/batch=1/series=1-16         	   90272	     36173 ns/op	     27645 samples/s	   25330 B/op	     338 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  143334	     29477 ns/op	     33925 samples/s	   26126 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  126537	     28418 ns/op	     35189 samples/s	   25839 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  122395	     41266 ns/op	     24233 samples/s	   25970 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	   98830	     36540 ns/op	     27367 samples/s	   25834 B/op	     339 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	   93550	     35801 ns/op	     27932 samples/s	   25518 B/op	     339 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  129067	     28506 ns/op	     35081 samples/s	   25759 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  127346	     28160 ns/op	     35511 samples/s	   25811 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  133495	     28026 ns/op	     35681 samples/s	   25846 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=1-16         	  131954	     32519 ns/op	     30751 samples/s	   25891 B/op	     340 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	   97443	     44915 ns/op	     22264 samples/s	   27444 B/op	     358 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	  110749	     41584 ns/op	     24048 samples/s	   27167 B/op	     357 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	  108921	     38219 ns/op	     26165 samples/s	   27252 B/op	     358 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	  103963	     47719 ns/op	     20956 samples/s	   27405 B/op	     357 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	  104288	     43504 ns/op	     22986 samples/s	   27394 B/op	     357 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	   93283	     45433 ns/op	     22010 samples/s	   27033 B/op	     357 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	   93907	     46750 ns/op	     21390 samples/s	   27024 B/op	     357 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	  107164	     47410 ns/op	     21092 samples/s	   27298 B/op	     358 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	   79352	     40236 ns/op	     24853 samples/s	   26770 B/op	     354 allocs/op
BenchmarkBatchSizeWrite/batch=1/series=64-16        	   85438	     46871 ns/op	     21335 samples/s	   26919 B/op	     355 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   76794	     58694 ns/op	    170376 samples/s	   60538 B/op	     582 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   62384	     59716 ns/op	    167460 samples/s	   60698 B/op	     581 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   58617	     54455 ns/op	    183638 samples/s	   60221 B/op	     581 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   72160	     59654 ns/op	    167633 samples/s	   60479 B/op	     582 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   71122	     62057 ns/op	    161142 samples/s	   60537 B/op	     582 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   75158	     52331 ns/op	    191092 samples/s	   60306 B/op	     582 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   57963	     56721 ns/op	    176303 samples/s	   60264 B/op	     581 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   74964	     60739 ns/op	    164640 samples/s	   60315 B/op	     582 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   58242	     60204 ns/op	    166101 samples/s	   60246 B/op	     581 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=1-16        	   74170	     52442 ns/op	    190687 samples/s	   60361 B/op	     582 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   13345	    330862 ns/op	     30224 samples/s	  224547 B/op	    2534 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   10000	    307945 ns/op	     32473 samples/s	  226134 B/op	    2533 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   10000	    329426 ns/op	     30356 samples/s	  226139 B/op	    2532 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   13046	    276251 ns/op	     36199 samples/s	  225432 B/op	    2534 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   10000	    300103 ns/op	     33322 samples/s	  225848 B/op	    2534 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   12852	    294912 ns/op	     33908 samples/s	  225865 B/op	    2532 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   10000	    337994 ns/op	     29586 samples/s	  225735 B/op	    2533 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   10000	    351366 ns/op	     28460 samples/s	  226129 B/op	    2534 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   13426	    283801 ns/op	     35236 samples/s	  226056 B/op	    2534 allocs/op
BenchmarkBatchSizeWrite/batch=10/series=64-16       	   11280	    370715 ns/op	     26975 samples/s	  223905 B/op	    2530 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   10000	    307004 ns/op	    325729 samples/s	  371228 B/op	    2329 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   15530	    372694 ns/op	    268316 samples/s	  371174 B/op	    2332 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   10000	    308441 ns/op	    324211 samples/s	  371230 B/op	    2329 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   10000	    323136 ns/op	    309467 samples/s	  371222 B/op	    2329 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   14491	    286220 ns/op	    349382 samples/s	  371542 B/op	    2332 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   13392	    325516 ns/op	    307204 samples/s	  371991 B/op	    2332 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   14378	    335075 ns/op	    298440 samples/s	  371587 B/op	    2332 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   15030	    221531 ns/op	    451405 samples/s	  371347 B/op	    2332 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   14856	    228824 ns/op	    437018 samples/s	  371407 B/op	    2332 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=1-16       	   15891	    226365 ns/op	    441765 samples/s	  371061 B/op	    2333 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    2422	   1530909 ns/op	     65321 samples/s	 1557959 B/op	   16248 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    2812	   1503181 ns/op	     66526 samples/s	 1548210 B/op	   16235 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3273	   1189456 ns/op	     84072 samples/s	 1570520 B/op	   16265 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3355	   1154502 ns/op	     86617 samples/s	 1570695 B/op	   16266 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3278	   1175350 ns/op	     85081 samples/s	 1570096 B/op	   16265 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3270	   1163843 ns/op	     85922 samples/s	 1570860 B/op	   16265 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3158	   1149334 ns/op	     87007 samples/s	 1567216 B/op	   16268 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3360	   1143824 ns/op	     87426 samples/s	 1571184 B/op	   16265 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3385	   1136094 ns/op	     88021 samples/s	 1568845 B/op	   16263 allocs/op
BenchmarkBatchSizeWrite/batch=100/series=64-16      	    3381	   1148602 ns/op	     87062 samples/s	 1569325 B/op	   16263 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4407	    829069 ns/op	    603086 samples/s	 1723014 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4228	    840135 ns/op	    595142 samples/s	 1723522 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4132	    838688 ns/op	    596169 samples/s	 1723833 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4468	    843936 ns/op	    592462 samples/s	 1722833 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4148	    835495 ns/op	    598448 samples/s	 1723781 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4402	    828536 ns/op	    603474 samples/s	 1723004 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4314	    829227 ns/op	    602971 samples/s	 1723264 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4461	    839053 ns/op	    595910 samples/s	 1722852 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4388	    825800 ns/op	    605474 samples/s	 1723056 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=1-16       	    4298	    824379 ns/op	    606517 samples/s	 1723314 B/op	    9973 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    1996	   1825610 ns/op	    273881 samples/s	 2876230 B/op	   26259 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    2016	   1873351 ns/op	    266901 samples/s	 2873282 B/op	   26257 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    1926	   1876896 ns/op	    266397 samples/s	 2872259 B/op	   26256 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    2018	   1850754 ns/op	    270160 samples/s	 2872803 B/op	   26256 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    1976	   1864112 ns/op	    268224 samples/s	 2879240 B/op	   26261 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    1969	   1891531 ns/op	    264336 samples/s	 2880183 B/op	   26261 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    2052	   1888937 ns/op	    264699 samples/s	 2868118 B/op	   26253 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    2036	   1890858 ns/op	    264430 samples/s	 2870295 B/op	   26254 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    2050	   1888358 ns/op	    264780 samples/s	 2868293 B/op	   26252 allocs/op
BenchmarkBatchSizeWrite/batch=500/series=64-16      	    2043	   1860398 ns/op	    268760 samples/s	 2869229 B/op	   26253 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    2241	   1650064 ns/op	    606037 samples/s	 3411009 B/op	   19498 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    2182	   1661764 ns/op	    601770 samples/s	 3412048 B/op	   19498 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1928	   2337505 ns/op	    427807 samples/s	 3417526 B/op	   19498 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1526	   2870386 ns/op	    348385 samples/s	 3371151 B/op	   19491 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1482	   2574745 ns/op	    388388 samples/s	 3371195 B/op	   19492 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1351	   2554087 ns/op	    391529 samples/s	 3371154 B/op	   19491 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1812	   2814369 ns/op	    355319 samples/s	 3371139 B/op	   19491 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1878	   2638959 ns/op	    378937 samples/s	 3371153 B/op	   19492 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1432	   2616289 ns/op	    382221 samples/s	 3371178 B/op	   19492 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=1-16      	    1311	   2391466 ns/op	    418154 samples/s	 3371146 B/op	   19491 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	    1232	   4070587 ns/op	    245665 samples/s	 4540877 B/op	   36852 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     795	   4302090 ns/op	    232445 samples/s	 4544653 B/op	   36862 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     746	   4095201 ns/op	    244188 samples/s	 4564394 B/op	   36876 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     981	   5461603 ns/op	    183096 samples/s	 4560938 B/op	   36862 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     694	   5800812 ns/op	    172390 samples/s	 4513417 B/op	   36793 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     741	   5238268 ns/op	    190903 samples/s	 4566400 B/op	   36877 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     594	   6041394 ns/op	    165525 samples/s	 4478837 B/op	   36753 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     711	   5442926 ns/op	    183725 samples/s	 4580623 B/op	   36886 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	    1147	   4626892 ns/op	    216128 samples/s	 4538788 B/op	   36850 allocs/op
BenchmarkBatchSizeWrite/batch=1000/series=64-16     	     835	   4589274 ns/op	    217899 samples/s	 4563696 B/op	   36876 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     219	  16645655 ns/op	    300379 samples/s	13648851 B/op	   95968 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     211	  16184777 ns/op	    308932 samples/s	13648637 B/op	   95967 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     231	  13516310 ns/op	    369923 samples/s	13648697 B/op	   95968 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     303	  15496065 ns/op	    322663 samples/s	13648562 B/op	   95969 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     319	   9478802 ns/op	    527493 samples/s	13648728 B/op	   95968 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     314	  14214392 ns/op	    351756 samples/s	13648697 B/op	   95970 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     331	  11200331 ns/op	    446415 samples/s	13648775 B/op	   95969 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     201	  15543861 ns/op	    321670 samples/s	13648793 B/op	   95969 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     250	  12928864 ns/op	    386732 samples/s	13648673 B/op	   95968 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=1-16      	     320	  12146924 ns/op	    411627 samples/s	13648595 B/op	   95969 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     238	  15779012 ns/op	    316877 samples/s	19879727 B/op	  115284 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     219	  15050041 ns/op	    332225 samples/s	19782691 B/op	  115200 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     232	  14703023 ns/op	    340066 samples/s	19886439 B/op	  115285 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     247	  14771030 ns/op	    338500 samples/s	19864899 B/op	  115276 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     193	  16336360 ns/op	    306066 samples/s	19818655 B/op	  115212 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     199	  16800964 ns/op	    297602 samples/s	19809002 B/op	  115207 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     248	  16914473 ns/op	    295605 samples/s	19864644 B/op	  115277 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     212	  15772492 ns/op	    317008 samples/s	19790769 B/op	  115202 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     165	  18787588 ns/op	    266133 samples/s	19869677 B/op	  115231 allocs/op
BenchmarkBatchSizeWrite/batch=5000/series=64-16     	     246	  15740559 ns/op	    317651 samples/s	19867230 B/op	  115277 allocs/op
PASS
ok  	github.com/iotopo/etsdb	725.710s
```
