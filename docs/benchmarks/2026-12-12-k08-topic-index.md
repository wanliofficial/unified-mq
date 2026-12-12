# K-08 基准：逻辑 offset 索引（全扫 vs 检索）

> 日期：2026-12-12　|　对应任务：`docs/kafka-remediation-plan.md` K-08
> 设计稿：[`docs/design/k08-kafka-offset-index.md`](../design/k08-kafka-offset-index.md)
> 脚本：[`test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl`](../../test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl)

## 1. 要回答的问题

K-08 之前，`broker_proto_kafka` 的每次 Fetch / Produce `base_offset` / ListOffsets
latest 都要从物理 offset 0 翻页，现场数「该 destination 在共享分区里的第几条」。
本基准回答两件事：

1. 分区达到 10 万 / 100 万条后，全扫到底有多慢；
2. 索引把这些操作降到什么程度，以及**降级点在哪**（从头读整段仍然是 O(n)）。

## 2. 环境与方法

| 项 | 值 |
|---|---|
| 机器 | AMD Ryzen 7 4800U（8C/16T，实测 `cpu MHz` 约 1397 空闲频率），15.7 GB 内存 |
| Runtime | Erlang/OTP 29，ERTS 17.1.1，`[jit:ns]`，16 scheduler |
| 存储 | `broker_storage_wal`，`data_dir=/tmp`（tmpfs 以外的普通盘），`require_durable_fs=false` |
| 分区 | 单 broker 分区（`P=0`），3 个 destination 交错写入（`kafka/a`、`kafka/b`、`kafka/c` 各约 1/3），2 个租户交错（`t1`/`t2`，`t2`≈1/5） |
| 记录 | payload 固定 100 字节，`reliability=os_buffer`（写入不逐条 fsync） |
| Fetch 上限 | 1 MiB payload（对齐 `max.partition.fetch.bytes`），每条另计 64 字节开销 |
| 计时 | `erlang:monotonic_time(microsecond)` 包住单次调用；**单机单次运行**，绝对值受后台负载影响，看数量级与跨规模对比 |

复现（仓库根目录；先 `rebar3 as test compile`，`epmd` 与本基准无关）：

```sh
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
erl -noshell -pa _build/test/lib/*/ebin \
    -eval '{ok,_,B}=compile:file("test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl",[binary,return_errors]),
           code:load_binary(k08_topic_index_bench,"test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl",B),
           k08_topic_index_bench:main(100000), init:stop(0).'
```

`main(1000000)` 即 100 万条。脚本每次 `rm -rf` 自己的数据目录后重填，所得分区只含
本基准的记录，不含其它协议数据。

计数器说明：

- `scanned`：索引 drain 时读过的物理记录数（建索引的一次性成本）。
- `fetched`：索引为一次 Fetch 读过的物理记录数（页粒度，≤256 条/页向上取整）。
  这是「Fetch 只读窗口、不读全分区」的直接证据。

## 3. 结果

### 3.1 10 万条

```text
appended 100000 records in 7.179 s (71.8 us/rec)
watermarks: committed=0 high=100001 (requested 100000)

full scan count over 100000 records: 2544107 us        # 2.54 s

cold first call: 107343 us -> warming                  # 首次查询 107 ms 返回 {warming,P}
cold catch-up (calls + background): 2166634 us over 13 calls (total A = 33334)

warm index fetches (limit 1048576 bytes):
  from        0:   471931 us    6393 rows  read 19200 physical
  from     8333:   537411 us    6393 rows  read 19712 physical
  from    16667:   636543 us    6393 rows  read 19456 physical
  from    32334:    59903 us    1000 rows  read 3232 physical

count_before(High) index: 67 us   count (latest) index: 37 us   full scan: 2310486 us
memory total: 54208816 bytes
index stats: #{fetched => 61600,lookups => 7,scanned => 100000}
```

### 3.2 100 万条

```text
appended 1000000 records in 68.635 s (68.6 us/rec)
watermarks: committed=0 high=1000001 (requested 1000000)

full scan count over 1000000 records: 26994377 us       # 27.0 s

cold first call: 108299 us -> warming                   # 仍 108 ms 返回，不等扫完
cold catch-up (calls + background): 28847088 us over 124 calls (total A = 333334)

warm index fetches (limit 1048576 bytes):
  from        0:   557852 us    6393 rows  read 19200 physical
  from     83333:   710347 us    6393 rows  read 19712 physical
  from   166667:   691016 us    6393 rows  read 19456 physical
  from   332334:    62087 us    1000 rows  read 3136 physical

count_before(High) index: 60 us   count (latest) index: 29 us   full scan: 26535097 us
memory total: 66032728 bytes
index stats: #{fetched => 61504,lookups => 7,scanned => 1000000}
```

## 4. 读数

### 4.1 计数类操作：秒级 → 微秒级

| 操作 | 10 万条 | 100 万条 | 增长 |
|---|---|---|---|
| 全扫 `count`（旧实现） | 2.31–2.54 s | 26.5–27.0 s | ≈10×（线性） |
| 索引 `count`（latest offset） | 37 µs | 29 µs | 不变 |
| 索引 `count_before(High)`（Produce base offset） | 67 µs | 60 µs | 不变 |

100 万条时 `count_before` 比全扫快约 **44 万倍**。这是 K-08 的主要收益：Produce 的
`base_offset`、ListOffsets `-1/-2`、空批的 latest offset 都不再随分区总量劣化。

### 4.2 有界 Fetch：成本跟「窗口」走，不跟「日志总量」走

同一个 1 MiB 上限，从不同逻辑 offset 取，**读到的物理记录数与耗时几乎不随总量变化**：

| 起点 | 10 万条：读/耗时 | 100 万条：读/耗时 |
|---|---|---|
| 0 | 19200 / 472 ms | 19200 / 558 ms |
| 1/4 | 19712 / 537 ms | 19712 / 710 ms |
| 1/2 | 19456 / 637 ms | 19456 / 691 ms |
| 尾部 1000 条前 | 3232 / 60 ms | 3136 / 62 ms |

10 万 → 100 万，日志总量涨 10 倍，而同一个窗口读的物理记录数**完全相同**
（19200 / 19712 / 19456）。这是「Fetch 从全扫变窗口读」的直接证据：锚点把逻辑 offset
映射到物理位置，之后只读「锚点 + 窗口」。

注意 1 MiB 窗口本身并不小：destination 密度 1/3、每条 164 字节（100 payload + 64 开销），
6393 条返回记录对应约 **1.9 万条物理记录**，所以「有界 Fetch」仍要约 0.5–0.7 s。这不是
索引的额外开销，而是「给客户端 1 MiB 数据」必须读出的量；把上限调小（末尾 1000 条示例）
耗时立刻降到 60 ms。

### 4.3 从头读整段仍是 O(n)（如实说明降级点）

`from 0` 且上限足够大时，索引必须把整段匹配记录都读出来交给客户端，这个成本无法消除
（客户端就是要全部数据）。索引消除的是「为了定位而扫过的前缀」和「每次 Produce 的全扫」，
不是「读取返回记录本身」。因此：

- 随机/中段/尾部 Fetch：O(窗口)，与分区总量无关（上表）；
- 从 0 读到尾：O(返回记录数)，与旧实现同量级——这是语义要求，不是回退。

### 4.4 冷启动代价：一次全扫，但不再阻塞

100 万条冷启动：首次查询 **108 ms** 返回内部 `{warming, P}`（本次请求回退旧全扫），
后台按块追赶，累计约 **28.8 s / 124 次调用**后索引完整。追赶总耗时与一次全扫（27.0 s）
同量级——这是「重建索引」的固有成本，Kafka 重建 `.index` 同形。

关键差别在**不阻塞**：旧实现把整段 drain 放进单个 `handle_call`，100 万条时超过 30 s
调用超时，且共享索引进程上的所有连接一起卡死（基准首轮就是这样崩溃的）。现在单次调用
至多 `?DRAIN_CHUNK = 4096` 条就返回，未追上时该请求走全扫（答案不变），后台继续追。

### 4.5 内存

`erlang:memory(total)` 从 54.2 MB（10 万）升到 66.0 MB（100 万），增量约 11.8 MB，
包含索引的锚点与检查点（两者各约每 256 条一个条目）以及基准自身的数据结构；未单独
隔离索引占用，仅作量级参考。

## 5. 结论

1. **计数类操作（Produce base offset / latest / empty batch）**：10 万与 100 万条均稳定在
   几十微秒，较全扫快 4–5 个数量级，且不随总量增长。
2. **有界 Fetch**：成本由返回窗口决定，与分区总量无关（10 万与 100 万读同一物理记录数）。
   尾部小窗口从秒级降到几十毫秒。
3. **从头读整段**仍是 O(n)，属语义必需，不作为索引收益宣称。
4. **冷启动**有一次性 O(n) 重建成本，但被切成有界块，不再阻塞共享索引进程或触发
   30 s 调用超时。

## 6. 局限

- 单机、单分区、单次运行；`count` 的微秒值在不同轮次会在 20–80 µs 间波动，属噪声，
  不影响「微秒 vs 秒」的结论。
- 未测多分区并发、多连接争用同一索引进程的吞吐；索引当前是单 gen_server 串行
  （见设计稿 §8 局限）。
- 未测时间戳 ListOffsets（`-3`/正时间戳）——该路径按设计仍线性扫，不在本基准范围。
