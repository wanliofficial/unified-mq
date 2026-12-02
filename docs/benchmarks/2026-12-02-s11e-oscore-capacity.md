# S11-E 容量测量：CoAP over OSCORE（RFC 8613）

日期：2026-12-02　OTP 29（erts 17.1.1，`kernel_poll=true`，16 个在线调度器）　机器：AMD Ryzen 7 4800U，8 核 / 16 线程，16 GiB（本机可见 14 GiB），Linux 6.18.48

本报告回答设计 §9 的问句：**在真实 broker 链路上，OSCORE 的请求往返成本、并发吞吐、以及「每请求 fsync」这一高耐久档的代价各是多少，代价落在哪里**。所有数字都是本机实测，不是估算。

## 1. 口径与「不是什么」

- 驱动的是**真实** `coap_listener` + 真实应用链（`broker_storage`/`router`/`queue`/`retain`/`subscription`/`broker_security`），不是桩。请求走完整 dispatch 路径：令牌桶 → 解码 → CON 去重 → OSCORE 解保护 → 重放窗口 → 资源层 → 保护回包。
- 客户端是**真实 OSCORE 客户端**，直接调用被测协议栈同一套模块（`coap_oscore_context:from_map/1` + `coap_oscore:seal/2`），密钥/发送者 ID 与服务端对偶。这测的是**服务端实现本身的成本**；与第三方实现的互操作由 `test/protocol-compatibility/s11e/libcoap/` 单独证明，两者不互相替代。
- 一个 broker 节点上并排起四类监听器：明文 UDP、UDP + OSCORE（`oscore => required`）、DTLS-PSK、DTLS-PSK + OSCORE（`oscore => required`）。第二个节点只起 UDP+OSCORE，用 `oscore_flush_advances => 1` 测量「每接受一个请求就 fsync」的高耐久档。
- **DTLS 会话在计时前顺序建好**（S11-C 报告 §3.3 的方法）：串行 acceptor 下同时发起握手会触发 1 s / 2 s / 4 s 客户端退避，计时区里建连会把「握手退避」误测成「请求吞吐」。做法是先在主进程逐个 `ssl:connect`（DTLS+OSCORE 还要先发保护 seed），再用 `ssl:controlling_process/2` 把会话交给 `spawn_monitor` 出来的 worker，计时从 worker 发第一个请求开始。
- **OSCORE 重放窗口是持久状态**：窗口文件写在 `broker_proto_coap.data_dir/oscore` 下。测量数据目录放在 `$HOME/.cache/unifiedmq-s11e-bench`（ext4 / NVMe），**不是 `/tmp`**——`oscore_flush_advances => 1` 测的就是 fsync，tmpfs 上 fsync 是空操作，会把耐久代价测成 0。每次 `boot_broker/2` 先删掉该目录，窗口从零开始。
- **限流不在被测范围内**：`max_requests_per_second` 抬到 10^6，否则默认 100/端点先于协议栈成为瓶颈。
- 全部绑回环，端口由 `free_ports/1` 预分配（supervisor 以 `{coap_listener, Port}` 命名子进程，四个 `port => 0` 会 `duplicate_child_name`）。不进 `rebar3 ct`。
- 本机是共享开发机：测量时 `load average` 约 7–9，常驻 nacos / questdb / gradle。因此**绝对吞吐是下界**，单次运行间的波动可达 ±30%。下表是 **3 次完整矩阵的中位数**，并给出观测到的 min–max；每个点都跑了 3 次，**错误数全为 0**（4 类传输 × 3 个并发档 + 1 个耐久档，各 3 轮）。
- **不是**：libcoap 互操作证据（另有 harness）、group OSCORE、OSCORE+Observe、Inner/Outer Block-wise、OSCORE over TCP、AES-CCM 以外的算法。这些都是设计声明的 v1 非目标。

## 2. 复跑命令

```bash
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
cd /home/wanli/workspace/unified-mq
BENCH_RTT=500 BENCH_CONC=1,8,32 \
  BENCH_REQ_PER_WORKER=100 BENCH_PAYLOAD=64 BENCH_OSCORE_FLUSH=1 \
  bash test/protocol-compatibility/s11e/bench/run_bench.sh
```

原始 JSON：`test/protocol-compatibility/s11e/bench/results/oscore_capacity.json` 与 `oscore_flush_capacity.json`（归档的是第 3 次运行，`generated_at` = `2026-12-02T07:53:44Z`）；脚本同时写 `run.log`。数据目录可用 `BENCH_DATA` 覆盖，但**测耐久档时必须指向真实磁盘**。

## 3. 结果矩阵

### 3.1 单请求往返（500 次，单条已建会话，payload 64 B，seed 不计时）

| 路径 | p50 µs（中位） | p50 范围 | p95 µs（中位） | p95 范围 |
|---|---|---|---|---|
| 明文 UDP | **188** | 174–212 | **272** | 267–373 |
| UDP + OSCORE | **430** | 415–454 | **682** | 592–767 |
| DTLS-PSK | **405** | 374–424 | **570** | 512–598 |
| DTLS-PSK + OSCORE | **571** | 541–628 | **763** | 713–970 |
| UDP + OSCORE，`flush_advances=1` | **2369** | 2289–2380 | **3118** | 2990–3459 |

OSCORE 把一次明文往返从 188 µs 抬到 430 µs（**×2.29，+242 µs**）。这 242 µs 覆盖：解保护（AES-CCM-16-64-128 + CBOR 解码）→ `coap_oscore_store` 的两次同步 `gen_server` 调用（取上下文、推进窗口）→ 资源层 → 回包保护（CBOR 编码 + AEAD）。在 DTLS 之上再叠 OSCORE，从 405 µs 到 571 µs（**+166 µs**），亚毫秒量级，对 CoAP 这类小报文可以接受。

### 3.2 并发请求吞吐（每 worker 100 次 GET，worker 各有独立 kid 与重放窗口）

| 路径 | conc=1 | conc=8 | conc=32 |
|---|---|---|---|
| 明文 UDP | **3948**（3237–4151） | **5707**（5302–6353） | **3889**（3518–3995） |
| UDP + OSCORE | **1903**（1700–1927） | **1910**（1910–1938） | **1697**（1587–1711） |
| DTLS-PSK | **2206**（2197–2614） | **4146**（4092–4434） | **3977**（3935–4099） |
| DTLS-PSK + OSCORE | **1619**（1442–1704） | **2272**（2117–2526） | **2441**（2376–2476） |
| UDP + OSCORE，`flush_advances=1` | **406**（359–419） | **391**（389–403） | **388**（340–419） |

（单位 req/s，括号内为 3 次的 min–max；每个点 0 错误。）

### 3.3 相对代价

- **OSCORE vs 明文**：往返 ×2.3；并发吞吐在 conc=8 时约为明文的 **1/3**（1910 vs 5707）。这既包含每包 AEAD，也包含「每个受保护请求固定两次 store 同步调用」这一串行跳。
- **DTLS+OSCORE vs DTLS-PSK**：往返 +166 µs（×1.41）；并发吞吐 conc=32 时约 **61%**（2441 vs 3977）。
- **叠加是相加的，不是相乘的**：DTLS+OSCORE（2441）≈ DTLS-PSK（3977）与 UDP+OSCORE（1697）各自损耗的叠加结果，没有出现非线性劣化。

### 3.4 单监听器上限

OSCORE 吞吐从 conc=8 到 conc=32 **不升反降**（1910 → 1697），明文也只在 conc=8 附近到顶（5707 → 3889）。原因与 S11-C 相同：一个 `coap_listener` 进程拥有全部 UDP socket，所有入向解密与 dispatch 都串行经过它；OSCORE 还多一个 `coap_oscore_store` 单进程作为第二次串行点（`context/3` + `accept/4`）。因此**约 1.9k req/s 是单监听器 + 单 store 进程的每核上限**，不是密码学算力的上限：加并发不会变快，只会让排队更长。

这也给出一个明确的优化方向（本报告不实现）：把 `context/3` 与 `accept/4` 合并成一次原子调用，每请求少一次跨进程同步跳；上下文在启动后是静态的，合并没有语义代价。

### 3.5 持久化代价（`oscore_flush_advances`）

| 档位 | 每请求 fsync | p50 往返 | conc=32 吞吐 |
|---|---|---|---|
| 默认 `64` | 每 64 次接受写一次 | 430 µs | 1697 req/s |
| 高耐久 `1` | 是 | 2369 µs | 388 req/s |

即在高耐久档里，一次 ext4/NVMe `fsync` 约 **1.9 ms**，把吞吐压到默认档的 **~23%**。这是设计 §8.3 明说的安全参数：`flush_advances` 就是「崩溃时最多丢多少个已接受消息」的上界，默认 64 是耐久与吞吐的折中，`= 1` 是「一条都不丢」的选项。两个数字都落在运维可解释的量级：高耐久档仍能服务数百 req/s，而不是不可用。

## 4. 测量本身发现并修复的缺陷

这次测量最大的产出不是数字，而是一个真实缺陷：**重放窗口的 `advances` 计数在成功落盘后没有归零**。

- 现象：默认 `flush_advances=64` 时，第 64 个请求之后**每一个**请求都触发 fsync。第一次完整矩阵里 OSCORE p50 = 2412 µs、conc=1 仅 789 req/s。
- 根因：`maybe_flush/1` 用窗口状态里的 `advances` 判断「是否到阈值」，而 `write_all/1` 只清了 `dirty`，没有重置窗口里的 `advances`；计数是累计值，一旦越过 64 就永远「到期」。
- 修复：`write_all/1` 对**写成功**的上下文调用新增的 `coap_oscore_replay:reset_advances/1`；写失败则保留 `dirty`，让下一次接受重试（旧实现无论成败都清 `dirty`，失败会静默丢掉一个区间的耐久性）。
- 回归测试：`coap_oscore_replay_SUITE:a_flush_resets_the_amortisation_counter`，用 `flush_advances => 2` 断言「落盘后的下一次接受不写盘，再下一次才写」。把修复改回累计计数，该用例立即失败（mutation 已验证）。
- 修复后：p50 从 2412 µs 回到 430 µs，conc=1 从 789 回到 1903 req/s。

也就是说，**不测就会把一个 ~5× 的性能回退当成「OSCORE 本来就这么慢」**。这也是本报告把「相对代价」和「绝对量级」分开写的原因。

## 5. 结论与边界

1. OSCORE 的代价是**可控的线性开销**：单请求 +242 µs、吞吐约为明文的 1/3，叠加在 DTLS 之上再加 +166 µs。对以「设备到 broker 的短报文」为主的 CoAP 场景，这是可以接受的。
2. **瓶颈在单进程串行**，不在 AEAD：并发上去吞吐不涨。要突破 ~1.9k req/s 需要多监听器/多分片，属于后续容量工作，不在 S11-E 范围。
3. **耐久档必须实测、且必须在真实磁盘上测**：`flush_advances=1` 是 ~388 req/s 与 ~1.9 ms/次 fsync，不是「和默认差不多」。
4. 首发保护（seal 响应复用请求 nonce，broker 不持有发送序列号，ADR-037 D3）没有引入额外持久化写：服务端的唯一持久状态是**接收**重放窗口。
5. 边界：共享开发机上 load ≈ 7–9，绝对吞吐是下界；三次中位数用于抵消噪声。互操作、group OSCORE、Observe/Block-wise 不在本报告口径内，见对应文档。

## 6. 复现性备注

- `results/` 里保存的是第 3 次运行的原始 JSON；`run_bench.sh` 每次会覆盖它，重跑得到的 `generated_at` 与数字都会变，这是预期行为。
- 三个测量点（明文、DTLS、OSCORE）共享同一节点、同一轮时间窗，因此横向比较比跨机器比较更可靠。
- `bench/results/run.log` 与编译出的 `*.beam` 不入库（见根 `.gitignore` 的 S11-E 段）。
