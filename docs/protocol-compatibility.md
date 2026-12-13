- **最近一次追加**：2026-12-13 **Kafka 日志保留删除协议面（K-10 增量 4）交付**——把增量 1–3 的保留原语接到线协议，客户端因此能看见并操作有界日志，而不是继续面对一个过期的 `log_start_offset`。**`DeleteRecords(21, v2)`**（逻辑删除，设计 D4）：只推进该 topic 的 `DeleteFloor` 并返回钳制后的 low watermark，**不删任何物理文件**——物理回收由保留驱动在所有 topic 都同意后再做；`-1` = 到最高水位、越界钳制到水位、低于当前起点的请求是 no-op（下限单调）；需 admin ACL（拒绝用错误码 29），未知分区 3，索引关闭/未追平 2（等待上限为请求 timeout 钳到 30 s，与挂起 Fetch 同界）。**ListOffsets `-2`** 返回 `logical_start`（`max(保留基准计数, DeleteRecords 下限)`；索引答，索引关闭/宕机时回退为「物理起点之下该 destination 的记录数」，同一答案、旧代价）；**Fetch** 应答携带真实 `log_start_offset`，`FetchOffset < logical_start` 回 `OFFSET_OUT_OF_RANGE(1)`（错误应答同样带有效起点，客户端无需再问一次即可 reset）；`?SUPPORTED` 增 `{?DELETE_RECORDS, 2, 2}`。证据：`kafka_conn_SUITE` 新增 3 例（`DeleteRecords` 推进起点且 ListOffsets `-2`/Fetch `log_start_offset` 跟随、`-1`/越界钳制与下限单调且起点后追加不重编号、ApiVersions 广告 21），套件 63→65；增量 1–3 的 12 例已在 `bdccc70`/`7b63de0` 落地。全量 `rebar3 ct` **2938 通过 / 0 跳过**（本轮 epmd 已起，多节点 dist 套件实际执行、0 失败）；`rebar3 dialyzer` 仅既有 `pulsar_conn.erl:255`；`rebar3 xref` **538**（基线 541，−3：增量 1–3 新增、此前无人调用的 API 被本增量消费）；`rebar3 as prod release` 装配成功（release 含 `kafka_retention.beam`/`kafka_topic_index.beam`）。设计 [`docs/design/k10-kafka-retention.md`](design/k10-kafka-retention.md)（D1–D8、五阶段全落地），清单 [`docs/kafka-remediation-plan.md`](kafka-remediation-plan.md) K-10 已打勾。此前：2026-12-01 **CoAP `coaps` 证书/mTLS（S11-D）交付**——`coaps` 复用 `broker_security_tls` 的**同一份**服务器证书与 CA（与 MQTT/WSS 同一 `tls` 块），`coap_listener:init_dtls/1` 按配置自动分叉（配了证书 → cert/mTLS，否则 `users` → PSK），`broker_security.coaps.credential_mode => auto|psk|cert` 可显式钉死；cert 模式下已验证客户端证书的 subject CN 作为 username 查同一张 `users` 表（`principal`=CN、`tenant`=`tenant_id(CN)`），`verify_peer`+`fail_if_no_peer_cert` 控制强制/可选 mTLS，`verify_none` 为加密-only（`principal=undefined`、ACL 无法拒绝，与明文 UDP 同口径）；新增导出 `broker_security_tls:common_name/1`、`dtls_listener_opts/0`。证据：`coap_dtls_cert_SUITE` **新套件 8 例**跑真实 DTLS 1.2 双向证书（openssl 临时 CA/服务端/客户端，显式 SAN/EKU 扩展文件），`broker_proto_coap` 整套 CT **141/141**（含原 132 + 8 例新套件 + 既有 17 例零回归）；两条源码级变异只打红预期例（伪 CN OID → 4 条 CN 依赖例；`allow_anonymous` cert 分支强制 false → 仅 `verify_none_is_encryption_only`）。**真实第三方客户端证据**：[`test/protocol-compatibility/s11d/libcoap/`](../test/protocol-compatibility/s11d/libcoap/) 用 libcoap v4.3.5 `coap-client`（非本仓库代码）打真实 mTLS 监听器 **7/7 PASS**——正例含 mTLS 下 3000 B 的 Block2 读回，负例（未知 CN / 无证书 / 异 CA / 明文打 DTLS 端口）断言的是服务端 `unknown_principal` 日志而非只看客户端超时；两条变验证实非空转（`verify_none` → 无证书例红，`nobody` 入 `users` → 未知 CN 例红）。**向后兼容**：`tls` 未启用时 `coaps` 与 S11-C 逐字节相同（仍 PSK），`coap_dtls_SUITE` **17/17** 零回归。全量 `rebar3 ct` **2310 通过 / 1 失败**——唯一失败是 `broker_cluster_conn_fsm_takeover_dist_SUITE:live_connection_zero_reconnect_on_owner_crash`（`{listener_recv,closed,<<>>}`，隔离跑 3 次 2 过 1 红，与 CoAP 无共享代码路径，属既有 flaky，如实留痕不掩盖）；dialyzer 仅 1 条既有 `pulsar_conn.erl:238`；xref **401**（基线 402，零新增 export 进入列表）；`rebar3 release` 装配成功。**过程中修掉一处自造缺陷**：新套件的 `set_or_unset/3` 吞掉 `undefined`，导致 `tls` 环境泄漏给后续套件（证书路径指向已删除目录），一次全量 CT 因此塌成 217 失败 / 497 跳过——已改为 `application:unset_env/2` 并单列提交。此前：2026-12-01 **Pulsar 订阅表 close/0 停机契约不变补上证据**——`pulsar_subscriptions:close/0` 是导出的、按注册名停机的运维/测试助手（`gen_server:stop(?MODULE)`），**无任何调用方、无文档**；既有的两个重启测试都用 pid 直接 `gen_server:stop(Old)`，从未走这个包装。其契约：调用返回时当前订阅表进程已死（`stop/1` 同步），随后 `permanent` 监督者拉起一个**新的**进程。新增 `pulsar_conn_SUITE:close_stops_the_registry_and_the_supervisor_restarts_it`：记录 `whereis` 的旧 pid，`close()` 后立即断言旧 pid 不再存活，再用既有 `wait_for_registry_restart/1` 等到同名的新 pid 且与旧 pid 不同。两个源码级变异各自只打红本例：把 `close/0` 改成 no-op 返回 `ok`、改成 `gen_server:cast(?MODULE, stop)`（cast 返回 ok 但 handle_cast 无 stop 分支、进程不退出）——两者都让旧 pid 仍存活。连跑 3 次单例稳定。`pulsar_conn_SUITE` 119→120、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **配置 bump/1 包装函数契约不变补上证据**——`broker_meta_config:bump/1` 是版本号自增的本地包装：`gen_server:call(?SERVER, {bump, Changed}, 5000)`。`broker_meta:bump_version/1`（已测）用**同一条 `{bump, Changed}` 消息直达 gen_server，绕过了这个导出包装**，因此 `bump/1` 本身无直接调用方、也从未被测试：一旦包装丢参（`Changed` 被丢弃）或跳过自增都会无人察觉。新增 `broker_meta_SUITE:config_bump_wrapper_increments_and_broadcasts`：订阅后 `bump(tenant_added)` 返回 `{ok, 1}`、收到 `{broker_config, 1, tenant_added}`，`cached_version()` 与 `broker_meta:version()` 均为 1；再 `bump(other)` 返回 `{ok, 2}` 并收到 `{broker_config, 2, other}`（payload 不被替换）。两个源码级变异各自只打红本例：把 `Changed` 换成 `undefined`（广播 payload 错）与改成返回 `cached_version()`（不自增、不广播，返回值非 `{ok, _}` 且收不到通知）。`broker_meta_SUITE` 14→15、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **A2A 投影 created_offset 访问器不变补上证据**——`a2a_task_projection:created_offset/1` 返回任务创建快照（首个事件）的 broker offset；任务即便后续更新，其「创建位置」仍指向起点，故必须读 `created_offset` 而非 `last_offset`。该导出**无任何调用方**、**从未被测试直接调用**（既有的 `folds_creation_to_completed` 只断言了 `last_offset`）。新增 `a2a_task_projection_SUITE:created_offset_accessor_is_the_first_event_offset`：用偏移 10/11/13 折叠出一条已更新的投影，断言 `created_offset/1` 返回 10、与 `last_offset`（13）不同。两个源码级变异各自只打红本例：改读 `maps:get(last_offset, ...)`（返回 13）与改读 `maps:get(seq, ...)`（返回 3）。`a2a_task_projection_SUITE` 8→9、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **配置 outbox 的 pending/0 读视图不变补上证据**——`broker_meta_outbox:pending/0` 是 `drain/0` 的读侧对应物：返回 `enqueue/2` 写入、尚未发布的配置事件，且按 seq 插入顺序（FIFO）。该导出**无任何调用方**（`drain/0` 已测、`pending/0` 从未被直接调用），一旦被改空、乱序或混入已发布行都无人察觉。新增 `broker_meta_SUITE:outbox_pending_is_the_read_view_of_unpublished_rows`：空 outbox 返回 `[]`；`enqueue` 两条后 `pending()` 与底层 `pending_outbox/0` 一致且顺序为 `[first, second]`、所有行无发布时间戳；无发布器时 `drain()` 发布 0 条、`pending()` 仍为 2 条。两个源码级变异各自只打红本例：`pending/0` 恒返回 `[]` 与返回 `lists:reverse(pending_outbox())`（顺序反转）。`broker_meta_SUITE` 13→14、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **集群 fencing token 结构不变补上证据**——`broker_cluster:token/1` 返回写入方携带的 fencing token `{node(), epoch_or_zero(Partition)}`：本节点名 + 该分区的当前 epoch。陈旧写入方的 token 不再匹配实时 epoch，这正是脑裂写入可被检测的依据。该函数导出、但**无任何生产调用方**（`guard_append`/`authorize_append` 各自重新推导 epoch）、也**从未被测试直接调用**（零覆盖）。新增 `broker_cluster_SUITE:token_reports_the_node_and_epoch`：`assign(0, node(), [node()], 2)` 后断言 `token(0) =:= {node(), 2}`；未知分区 `token(99) =:= {node(), 0}`（无元数据时 epoch 回退 0，任何正 epoch 校验都会 fail-closed）。两个源码级变异各自只打红本例：把 epoch 恒返回 0（已知分区得到 {node(),0} 而非 {node(),2}）与交换元组顺序为 `{Epoch, Node}`。`broker_cluster_SUITE` 25→26、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **事件去重表 size/reset 管理契约不变补上证据**——`broker_event_dedup:size/0`（报告去重窗口当前跟踪的 key 数）与 `reset/0`（清空整张表）是去重窗口的管理/可观测契约，但二者**无任何生产调用方**（生产只用 `check/2`）、也**从未被测试直接调用**（零覆盖）。新增 `broker_event_SUITE:dedup_size_and_reset_track_the_table`：空表 `size()=0`；`check/2` 首次插入后 `size()=1`，重复 `check` 不重复计数仍为 1；第二个 key 后 `size()=2`；`reset()` 后 `size()=0` 且之前见过的 key 重新变 fresh（证明确实清空）；服务停止后 `size()` 按 ETS 语义返回 `undefined`、`reset()` 经 catch 返回 ok。两个源码级变异各自只打红本例：`reset/0` 改成 no-op（清空失效、size 不回 0）与 `size/0` 恒返回 0（插入后计数不增）。`broker_event_SUITE` 38→39、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **Pulsar MessageId 线结构不变补上证据**——`pulsar_codec:message_id/1` 构造 Pulsar MessageId 的 wire 字节（ledgerId=1 单账本、调用方提供的 entryId、partition=-1 未分区），broker 在每条 send-receipt 中把 producer-name 和 sequence-id 盖进该结构，字段号或值错了会静默给每条消息贴错标签。该函数此前**从未被任何测试直接调用**（零覆盖；`pulsar_conn_SUITE` 有手工重写的同名本地函数）。新增 `pulsar_codec_SUITE:message_id_wire_structure`，对 entryId=0 和 42 各做一次字节级比对，断言实际输出等于期望的 `[tag1][varint(1)][tag2][varint(EntryId)][tag3][varint(-1)]`。两个源码级变异各自只打红本例：交换字段号 1↔2（ledgerId 与 entryId 互换，字节布局错乱）与把 partition 从 -1 改成 0（字节不匹配）。`pulsar_codec_SUITE` 36→37、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **Kafka 布尔编解码往返不变补上证据**——`kafka_codec:bool/1`（编码）与 `get_bool/1`（解码）是 Kafka 线协议的单字节布尔表示（0=false、1=true），生产路径 `kafka_conn.erl:384` 用 `get_bool/1` 解出 `allow_auto_topic_creation` 等字段，但二者此前**从未被任何测试直接调用**（零覆盖）。若编码值互换或解码模式互换，broker 会把客户端的 `true` 读成 `false`（或反之），只有真实客户端遇到该 flag 时才会暴露。新增 `kafka_codec_SUITE:bool_roundtrip`（对 true/false 各做一次 `get_bool(bool(V))` 往返，并断言带尾随字节时解码返回正确值与剩余数据）；两个源码级变异各自只打红本例：交换 `bool/1` 的 0/1 编码（往返不等）与交换 `get_bool/1` 的 0/1 模式（解码反转）。`kafka_codec_SUITE` 13→14、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **CoAP Content-Format 全注册码双向映射不变补上证据**——`coap_codec:content_format_id/1` 与 `content_format_name/1` 是 IANA CoAP Content-Format 注册码（RFC 7252 §12.3、RFC 8610 等）与 broker 内部 atom/tuple 形式的双向映射。原有 `content_format_id_and_name_agree` 只测了 10 个注册码中的 2 个（text_plain↔0、link_format↔40），其余 8 个（octet_stream↔42、json↔50、cbor↔60，含裸 atom 与 `{app, subtype}` 两种形式）从未被调用，未知码的 `undefined` 回退也从未被触发。映射错误会静默在 wire 上错标 content-type。新增 `coap_codec_SUITE:content_format_covers_every_registered_code_and_rejects_unknown`（正向 10 码全覆盖、反向 5 码全覆盖、未知码与未知 atom 名回退 `undefined`）；两个源码级变异各自只打红本例：M1 `content_format_id/1` 把 `octet_stream` 映射到 50（`assertEqual(42, content_format_id(octet_stream))` 红）与 M2 `content_format_name/1` 未知码回退改成 `{unknown, unknown}`（`assertEqual(undefined, content_format_name(99))` 红）。`coap_codec_SUITE` 48→49、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-12-01 **CloudEvents `to_map/1` 记录→map 适配不变补上证据**——`broker_event_codec:to_map/1` 把 `#cloud_event{}` 记录适配成 map（供 `#broker_message{}.event` 的 map 槽位，ADR-009 §9.1 冻结）：它丢弃值为 `undefined` 的可选字段、永远保留 `extensions`（缺省 `#{}`）、对已是 map 的输入返回同一 map。该函数已导出但从未被任何测试调用；若 `undefined` 过滤器回归，缺席的可选字段会以原子 `undefined` 混入事件视图（`maps:is_key` 失真）；若 map 输入分支被改写，已成型的事件会被静默重塑。两者都只在消费者读字段时暴露。新增 `broker_event_SUITE:to_map_drops_undefined_and_keeps_extensions`（最小记录断言四个必填字段 + `extensions` 存活、六个可选字段缺席；满字段记录断言 subject/datacontenttype/dataschema/extensions/data 全部保留；map 输入断言原样返回）；两个源码级变异各自只打红本例：`to_map/1` 去掉 `V =/= undefined` 过滤（`subject` 以 `undefined` 泄漏、`badmatch,true`）与把 map 恒等分支改成返回 `#{}`（`badmatch,#{}`）。`broker_event_SUITE` 37→38、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-11-30 **AMQP basic.properties 全字段往返不变补上证据**——`amqp_codec:encode_properties/1` 与 `decode_properties/1` 处理 14 个 basic.properties 字段（content_type, content_encoding, headers, delivery_mode, priority, correlation_id, reply_to, expiration, message_id, timestamp, type, user_id, app_id, cluster_id），每个字段有独立的 flag bit 与 wire type（shortstr/table/octet/longlong）。但此前的 `properties_roundtrip_with_ce_headers` 只测试了 4 个字段（content_type, headers, delivery_mode, priority），其余 10 个字段（包括 AMQP 关联字段 correlation_id/reply_to/expiration 与 CloudEvents 字段 message_id/timestamp/type）从未被往返测试。若任何字段的 flag bit 错误、wire type 不匹配、或某个字段从编解码中静默丢失，只有真实客户端使用该字段时才会暴露。新增 `amqp_codec_SUITE:properties_roundtrip_covers_every_field`（一次性编码全部 14 个字段并断言解码后的 map 与输入完全相等、无多余 key、无缺失 key）；一个源码级变异（`cluster_id` 的 wire type 改为无效 atom）只打红本例（`function_clause` at encode）。`amqp_codec_SUITE` 17→18、dialyzer 1 条 pre-existing `pulsar_conn.erl:238` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-11-30 **WAL `scan/1` GC 文件系统入口不变补上证据**——`wal_gc:scan/1` 是 GC 唯一读取文件系统的入口：`plan/3` 的每个删除决策都基于它构建的 `{partition, dir, total_bytes, segments}` map，但此前的所有测试都手工构造该 map，扫描器本身从未被执行。若分区 id、字节数、目录过滤逻辑回归，GC 会静默盲区或误删，而现有测试全绿。新增 `wal_gc_SUITE:scan_reads_the_partition_layout_from_disk`（在 `priv_dir` 下构造真实目录树：分区 7 含两个真实 segment 文件 `segment-…0001.log` 3 字节和 `segment-…0004.log` 5 字节；数字文件 `8` 和非数字目录 `not-a-partition` 不是分区；空数字目录 `9` 以 `total_bytes=0, segments=[]` 出现；`scan(<absent>)` 返回 `[]`）；两个源码级变异各自只打红本例：`total_bytes` 计算只取首段大小（`badmatch,4`）与 `segment_info/2` 的 `size` 字段归零（`badmatch,5`）。`wal_gc_SUITE` 10→11、dialyzer 新增 1 条 pre-existing `test_server:lookup_config/2` unknown（非本改动引入）、xref 402 不变（本改动零新增 unused-export）。此前：2026-11-30 **Pulsar 已拆分 batch 的非 batch 投递元数据修复**——存储层已把 batch 拆成普通单条 payload，但投递元数据仍带 `num_messages_in_batch=1`，导致官方 Java 客户端按序列化 batch 重新解析普通 payload 并静默丢弃。现在投递单条记录时省略该字段；两个连接回归（batch 拆分投递、元数据往返）在修复前均以 `expected undefined / got 1` 失败，修复后通过。此前：2026-11-30 **Pulsar 并发 SEEK、consumer incarnation 与 WAL 截断整改**——SEEK 结果携带订阅 generation，连接仅在本地仍持有同一个 pending token 时应用 registration，迟到的成功结果不会覆盖新代际；FLOW/ACK/negative-ACK/SEEK/unsubscribe/close 全部在 registry 原子校验调用方持有的 registration，旧 consumer 操作返回 `ConsumerNotFound`（13）。topic 相对逻辑 MessageId/receipt 依赖分区物理历史，WAL 截断后不再把截断区间当成零条记录：新订阅无法重建历史时拒绝创建，已有订阅遇到物理空洞时停止投递，producer 无法可靠换算 receipt 时关闭连接，避免复用 ID。consumer 与 registry 订阅身份分别增加累计字节上限（默认 1 MiB/16 MiB），非 durable 订阅删除时归还 registry 配额。新增 11 个确定性回归（含官方 Java 客户端 `CommandSubscribe.force_topic_creation` 字段类型兼容与连接退出清理），Pulsar 编解码与连接套件 **155/155**。此前：**WAL `retention_info/1` GC 数据不变补上证据**——`wal_writer:retention_info/1` 返回 GC 所需的水位标记与目录事实（`committed`, `truncate_before`, `high`, `active_segment`, `retired`），但此前**从未被任何测试调用**（零覆盖）；若任何字段回归（如漏掉 `retired`、`committed` 写错），GC 会静默丢失或遗漏 segment，直到生产环境跑 GC 才暴露。新增 `wal_writer_SUITE:retention_info_reports_the_gc_facts`（`segment_max_records=3` 写 8 条触发 2 次 rotation，`advance_committed(8)` + `truncate(4)`，断言返回 map 含全部 7 个字段、`retired` 非空）；两个源码级变异各自只打红本例：`handle_call(retention_info, ...)` 漏掉 `retired` 字段（map 红）与把 `committed` 硬编码为 `0`（`assertEqual 8` 红）。`wal_writer_SUITE` 20→21、dialyzer 0、xref 382 不变（本改动零新增 unused-export）。此前：2026-11-29 **retain 覆盖后 bytes 收缩不变补上证据**——`broker_retain:insert/2` 在覆盖已有主题时按 `bytes = S#st.bytes - OldBytes + size_of(Msg)` 重算总字节数，所以用更小的 payload 替换时 `bytes` 仪表必须收缩；缺失减法会inflate 仪表、令 `max_retained_bytes` 溢出检查过早触发，双重减法会under-count、让 store 静默超限。`overwrite_keeps_one_entry_per_topic` 只覆盖了替换为更大 payload 的情形（bytes 从 6 变 18），bytes 收缩这条分支零覆盖。新增 `broker_retain_SUITE:overwrite_shrinks_bytes_when_the_payload_is_smaller`（先用 `<<"v1-and-longer">>` 填主题、再替换为 `<<"s">>`，断言 `OldBytes - NewBytes` 恰好等于旧新值大小之差）；两个源码级变异各自只打红本例：`insert/2` 删掉 `- OldBytes`（bytes 不收缩反而膨胀）与把 `+ size_of(Msg)` 写成 `- size_of(Msg)`（双重减法、bytes 过度收缩）。`broker_retain_SUITE` 17→18、dialyzer 0、xref 382 不变（本改动零新增 unused-export）。此前：2026-11-29 **AMQP vhost 隔离落地**——`connection.open` 只接受 `broker_proto_amqp.vhosts` 配置的 virtual host（默认 `[<<"/">>]`），未知 vhost 回连接错误 530；exchange/queue/binding/consumer 注册表全部按 vhost 分键，默认 `/` 继续映射存储队列 `amqp/<queue>`，其它 vhost 使用 `amqp/vh/<base64url(vhost)>/<base64url(queue)>` 并保留默认 vhost 的 `vh/` 前缀，避免存储名拼接碰撞。新增四个线协议回归（跨 vhost 拓扑与消息隔离、存储名碰撞与保留命名空间、未知 vhost 拒绝、非默认 vhost 独占队列断连清理），AMQP CT **159/159**、`amqp_conn_SUITE` **98 例**；真实第三方客户端证据仍为 23/23。此前：2026-11-29 **STUN `attribute/3` replace-or-append 不变补上证据**——`stun_codec` 的 `attribute/3` 对已存在的属性类型执行「删旧补新」（`[{Type, Value} | lists:keydelete(Type, 1, Attrs)]`），保证同类型属性在一条 STUN 消息里唯一（RFC 8489 §14：重复属性让接收方的选择任意化）。`attribute/2` 读值与 `attribute/3` 的 replace-or-append 行为此前只经 `software_attribute_is_comprehension_optional` 间接覆盖（`attribute/2` 读 SOFTWARE），`attribute/3` 的「不重复」不变量零断言。新增 `stun_codec_SUITE:attribute_3_replaces_not_duplicates`（现有 `{16#0006, <<"alice">>}` 调用 `attribute(Attrs, 16#0006, <<"bob">>)` 后断言长度仍为 2、值变为 `<<"bob">>`、另一属性 untouched、新类型 absent 时长度 3 且值正确）；两个源码级变异各自只打红本例：`lists:keydelete` 删成 `lists:filter`（留旧值 → 长度 3 红）与 prepend 改 append（顺序逆转 → `assertEqual` 红）。`stun_codec_SUITE` 21→22、dialyzer 0、xref 382 不变（本改动零新增 unused-export）。此前：2026-11-29 **Pulsar batch 单消息空 payload 体往返补上证据**——一个 batch 内的单消息按 `[meta_size][SingleMessageMetadata][payload]` 排列，单消息的 body 为空（payload_size=0）时，拆分 `<<Payload:PSize/binary, Rest/binary>>` 必须给出空 Payload、且**不**吃掉紧随其后的下一条消息的 `[meta_size]` 头。`batch_payload_roundtrip` 只带非空单消息 payload（`<<"a">>`/`<<"bb">>`），batch 内零字节消息体这条 per-message 边界零覆盖（它是 round-23「空 payload 体」的 batch 级对应物，但边界在 per-message 拆分而非外层 payload 段）。新增 `pulsar_codec_SUITE:batch_message_with_empty_payload`（首条空 payload、次条 `<<"bb">>`，断言首条 payload_size=0/Payload=<<>>、次条头完整、payload=<<"bb">>）；两个源码级变异各自只打红本例：`decode_single_metadata` 把 `payload_size` 从字段 3 误读成字段 4（payload_size 落默认 0、第二条错位）与外层 `num_messages_in_batch` 从字段 11 误读成字段 10（落 undefined）。`pulsar_codec_SUITE` 16→17、全量 CT 见下方证据、dialyzer 0、xref 375 不变。此前：2026-11-29 **Pulsar 空 payload 体往返补上证据**——`pulsar_codec:decode_payload/1` 在读 magic+crc32c 后按 `<<MetaSize:32, Tail/binary>>` 拆出 metadata 与消息体，当 Tail 恰为 MetaSize 字节时消息体为空（`<<>>`）。payload 用例此前都带非空 body（`<<"hello">>`/`<<"data">>`/`<<"raw">>`），零字节消息体这条路径只在命令帧层（无 payload 的命令）被试过，从未穿过带 checksum 的 payload 段。新增 `pulsar_codec_SUITE:empty_payload_roundtrip`（编码 metadata+magic+crc+零字节 body，解码须回 `{seq=7, <<>>}`）；两个源码级变异各自只打红本例：magic+crc 分支的 guard 由 `byte_size(Tail) >= MetaSize` 改成 `> MetaSize`（空体被判 `truncated_metadata`）、metadata/body 拆分多读一字节（`Meta:(MetaSize+1)` → 空体时模式匹配 badmatch）。`pulsar_codec_SUITE` 15→16、全量 CT **2165/2165**、dialyzer 0、xref 375 不变（含本分支 3 个 AMQP/agent_rpc 提交引入的 unused-export，本改动零新增）。此前：2026-11-29 **Kafka `nullable_bytes` 编解码往返补上证据**——`kafka_codec` 有三个平行的 `nullable_*` 家族（string/bytes/array），各自为 `undefined` 写 -1 长度哨兵、并由对应 `get_*` 读回。string 与 array 两对在 `string_bytes_array_roundtrip` 里已有编解码级断言，**唯独 bytes 这对没有**：`nullable_bytes(undefined) -> int32(-1)` 与 `get_nullable_bytes` 对 `int32(-1)` 的 `undefined` 解码此前只经 `kafka_conn_SUITE` 的 Produce 请求路径间接覆盖，纯编解码层零断言。新增 `kafka_codec_SUITE:nullable_bytes_roundtrip`（断言 `undefined`↔`int32(-1)` 双向、且_present_ 值 `<<"batch">>` 仍正常往返不被哨兵吞掉）；两个源码级变异各自只打红本例：`nullable_bytes(undefined)` 改写 `int32(0)`（编码端 `expected int32(-1)` 红）与 `get_bytes` 把 `-1` 解成 `{<<>>, R}` 而非 `{undefined, R}`（解码端 `expected {undefined,<<>>}` 红）。`kafka_codec_SUITE` 11→12、全量 CT **2122/2122**、dialyzer 0、xref 369 不变（注：后续 3 个 AMQP/agent_rpc 提交把基线抬到 375）。此前：2026-11-29 **MQTT-SN 休眠计数游标 `mqtt_sn_asleep` 跨睡眠→唤醒闭环不变补上证据**——listener 用 `mqtt_sn_asleep` gauge 维护「当前睡眠会话数」的实时 census：`handle_cast({sn_sleep, Pid})` 在 grant 时 `gauge_add(mqtt_sn_asleep, 1)`（`release_sleep` 唤醒时 −1、`forget` 过期时 −1）。`broker_metrics:gauge_add/2` 直接回新值，census 可被读取。此前的休眠用例只观测**线缆行为**（DISCONNECT 回显、积压送达、被拒 DISCONNECT 0、超时过期），从不读 gauge：若 grant 漏 +1、或 `release_sleep` 漏 −1，operator 看的 census 会**静默漂移**，无人察觉。新增 `mqtt_sn_conn_SUITE:sleep_asleep_gauge_tracks_the_census`（记录起始值 → 申请睡眠后断言 +1 → PINGREQ 唤醒后断言回到起始值）；两个源码级变异各自只打红本例：grant 时删 `gauge_add(mqtt_sn_asleep, 1)`（唤醒后仍停在起始值、`assertEqual(Base+1, …)` 红）与 `release_sleep` 删 `gauge_add(mqtt_sn_asleep, -1)`（唤醒后停在起始值+1、最终断言红）。`mqtt_sn_conn_SUITE` 34→35、全量 CT **2121/2121**、dialyzer 0、xref 369 不变。此前：2026-11-28 **CoAP Observe 的 Max-Age 窗口续活（通知刷新）补上证据**——`coap_observe:next_seq/3` 在每次通知时同时推进序列并盖 `last_notified => NowMs`，所以 Max-Age 窗口是「距最后一次通知」而非「距注册」；`sweep_observes` 据此判断是否过期。`observe_max_age_expires_relationship` 只测了静默关系到期死亡，从未测活跃关系续活：若 `next_seq` 漏盖 `last_notified`，窗口会自注册起算、活跃关系也会在一个 Max-Age 后被误杀。新增 `coap_listener_SUITE:observe_max_age_renews_on_notification`（3 s 窗口：~0 s 通知一次、等 2 s、~2 s 再通知一次续活窗口到 ~5 s、再等 2 s 后 PUT 仍须收到 v3——此时距上次通知仅 ~2 s 在窗口内，但距注册已 ~4 s 超窗）；一个源码级变异（`next_seq` 不刷新 `last_notified`）只打红本例（第三个 PUT 拿不到通知、超时）。`coap_listener_SUITE` 21→22、CoAP 七套 124→125、全量 CT **2006/2006**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 休眠超时使会话过期补上证据**——`mqtt_sn_conn_SUITE` 的休眠用例只测过「醒来」（`sleep_then_pingreq_wakes_and_delivers_the_backlog`、`sleep_drops_qos0_but_delivers_qos1_after_wake`）与「被拒」（`sleep_cap_denies_the_second_sleeper`），但客户端申请休眠后**再也不回来**的路径零覆盖。`handle_info({timeout, Ref, sleep_expired}, ...)` 的注释明确：「The client asked to sleep until now and never came back. The session is over... messages are still in the partitions for its next CONNECT.」——会话以 `normal` 停止（因此**不发布 Will**，`abnormal(normal) -> false`）、listener 遗忘其会话。若此路径回归（`sleep_expired` 不停止、或 `enter_sleep` 不上膛定时器），会话会**永不死亡**，客户端的 PINGREQ 会唤醒一个本应消亡的会话。新增 `mqtt_sn_conn_SUITE:sleep_expires_the_session_if_the_client_never_wakes`（睡眠 1 秒后从不唤醒，等 1.5 秒后 PINGREQ 收到 DISCONNECT 0 即 §6.13「不知道此客户端」）；两个源码级变异各自只打红本例：`sleep_expired` 返回 `{noreply, St}`（会话继续存活、PINGREQ 收到 PINGRESP → 超时）与 `enter_sleep` 不上膛 `sleep_timer`（会话永不死亡 → 超时）。`mqtt_sn_conn_SUITE` 33→34、全量 CT **2005/2005**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 休眠容量上限拒绝第二个睡眠者补上证据**——`mqtt_sn_conn_SUITE` 的 `sleep_then_pingreq_wakes_and_delivers_the_backlog` 验证了单个睡眠者从申请到唤醒的全流程，但 listener 的 `max_asleep_clients` 上限（并发睡眠者数）从未被测。`handle_cast({sn_sleep, Pid}, ...)` 的注释明确：「Refusing the *sleep* is not refusing the connection: the spec has no packet to say 'too many sleepers', so the gateway answers the DISCONNECT and then behaves as if the client had disconnected for good. Silence (pretending it slept) would lose messages later.」若此路径回归（无条件 grant），第二个睡眠者会假装成功、后续消息静默丢失。新增 `mqtt_sn_conn_SUITE:sleep_cap_denies_the_second_sleeper`（`max_asleep_clients=1`）：第一个睡眠者占槽（PINGREQ → PINGRESP 正常唤醒），第二个被拒（conn 以 `normal` 停止、listener 遗忘其会话，PINGREQ → DISCONNECT 0 即 §6.13「不知道此客户端」）。两个源码级变异各自只打红本例：`sn_sleep` 无条件 grant → 第二个睡眠者 PINGREQ 收到 PINGRESP 而非 DISCONNECT；`sn_sleep` 无条件 deny → 第一个睡眠者 PINGREQ 收到 DISCONNECT 而非 PINGRESP。`mqtt_sn_conn_SUITE` 32→33、全量 CT **2004/2004**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 休眠中 QoS 0 发布丢失、唤醒后积压只含 QoS 1 补上证据**——`mqtt_sn_conn_SUITE` 的 `sleep_then_pingreq_wakes_and_delivers_the_backlog` 验证了 QoS 1 积压在唤醒后送达，但休眠中 QoS 0 发布的去向从未被测。`enter_sleep/1` 明确注释「Sleep = detach. QoS 0 is gone by definition (it never entered storage)」——但 `refute` 型不变量在缺少显式用例时无法抵御回归：若 `enter_sleep` 不再 detach（改为 attach），休眠中 QoS 0 发布会被内联投递，客户端在唤醒前就收到；若 `catch_up` 停止读取分区页，唤醒后积压为空，QoS 1 丢失。新增 `mqtt_sn_conn_SUITE:sleep_drops_qos0_but_delivers_qos1_after_wake`：订阅者休眠期间发布一条 QoS 0 和一条 QoS 1，唤醒后断言 QoS 0 不在积压中、QoS 1 正常送达。两个源码级变异各自只打红本例：`enter_sleep` 中 `detach` 替换为 `attach` → QoS 0 漏出（`refute` 捕获 `unexpected_packet`）；`catch_up_pages` 页读取上限 8→0 → QoS 1 超时。`mqtt_sn_conn_SUITE` 31→32、全量 CT **2003/2003**、dialyzer 0、xref 365 不变。此前：2026-11-28 **CoAP Observe 一个观察关系放弃后另一个仍存活（隔离）补上证据**——`coap_listener_SUITE` 的 CON-Observe 用例此前只测过**单个**观察的重传与放弃（`observe_con_retries_then_gives_up`：一个观察收不到 ACK → 重传耗尽预算 → 放弃）。但同一目的上**两个**观察共享一条 exclusive 订阅的隔离不变量零覆盖：`cancel_pending_map/2` / `maybe_unsubscribe/2` / `maybe_detach/1` 的注释明确强调「一关系的拆除不得取消另一个仍需该过滤器的关系」——若 `maybe_unsubscribe` 无条件退订、或 `maybe_detach` 无视表大小无条件 detach，B 的订阅/会话会被 A 的放弃连带拆掉，B 的流**静默饿死**。新增 `coap_listener_SUITE:observe_give_up_of_one_keeps_the_other`：A、B 两个独立 UDP socket 以 CON 观察同一目的，A 始终不 ACK、B 每次 ACK；两次发布两者都收到，随后 drain 掉 A 自己的重传让其预算耗尽（`observe_ack_timeout_ms=300`/`observe_max_retrans=2`）真正放弃；决定性断言是 A 放弃后 B（在**同一条共享订阅**上）仍收到带更新 Observe 序列的新通知（token 为 B、序列 > 上一通知）。两个源码级变异各自只打红本例：`maybe_unsubscribe` 忽略 `StillObserved` 无条件退订 → B 饿死超时；`maybe_detach` 无视表大小无条件 detach → B 饿死超时。`coap_listener_SUITE` 20→21、全量 CT **2002/2002**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 多延迟 Will 的投递顺序与重挂补上证据**——`mqtt_sn_conn_SUITE` 的延迟 Will 用例只测过**单个**延迟（`delay=0` 即发、`delay>0` 推迟、`cancelled_by_reconnect`），从未叠加两个不同 `Will Delay Interval`。listener 的 `nearest_due_ms/2` 取表里**最早**的 deadline 上膛、`scan_deferred_wills/1` fire 后**重挂**到幸存者——这两个属性（顺序 + 重挂循环）零覆盖：一处 `min`→`max` 会让后到期的先发，一处漏掉重挂会让第二个 Will 被永久搁置。新增 `mqtt_sn_conn_SUITE:will_delay_fires_the_nearest_first_and_re_arms_for_the_rest`（1s 与 4s 两个延迟 Will 叠放，断主后先断言 1s 者先到且 2.5s 窗口内无其它、再断言 4s 者到）；两个源码级变异各自只打红本例。`mqtt_sn_conn_SUITE` 30→31、全量 CT **2001/2001**、dialyzer 0、xref 365 不变。此前：2026-11-28 **A2A 启动重放（`a2a_task_recovery`）补上证据**——§4.15.2 声明的恢复语义（offset 0 全量重放、`history_lost` 补一条终态、重复 boot 幂等、非法迁移记日志不改写）此前只有纯 fold 的投影测试；真正驱动 `recover/0` 的 boot 路径**零覆盖**（`a2a_task_recovery` 在全部套件里从未被引用）。新增 `a2a_task_recovery_SUITE` 4 例，直接经 `a2a_event:append/5` 写日志、再 `recover/0`、从 registry 读回投影断言。四个源码级变异各自只打红对应的那一例：日志排序反向 → 重放例红（WORKING 变 FAILED）；repair 只构造事件不 append → `history_lost` 例红（1 条而非 2 条）；去掉 repair 幂等识别 → 重复 boot 例红（2 条变 4 条）；fold 把非法迁移直接应用 → 损坏历史例红（COMPLETED 变 WORKING）。全量 CT **2000/2000**（4 个 fresh-VM 批次，124 个 app 套件 + 2 个 extra），dialyzer 0、xref 365 不变。此前：2026-11-28 **出站 Push 的退避调度纠偏**——`a2a_push_worker` 是单 FIFO + 单 timer：定时器消息一到就取队头发送，与那条消息本属于哪一条投递无关。后果有二：一条在退避等待的旧投递把**新任务的首次投递**堵在后面（`push` 组内此前零测试，属真实可观测缺陷），且任何一次唤醒都会让队头那条**早于自身退避**重试。现每条 pending 行带自己的 `due`、队列按 `due` 升序排列、唯一定时器永远为上膛最早到期的那一条（`epoch` 标号让被取代的定时器消息变成 no-op），退避语义（`push_base_backoff_ms`/`push_max_backoff_ms`/`push_max_attempts`/`push_ttl_ms`）一字未动；新增 `a2a_stream_push_SUITE:a_fresh_delivery_is_not_queued_behind_a_backing_off_one` 与 `a_retry_waits_for_its_own_backoff`（`push` 组 5→7、`a2a_stream_push_SUITE` 20→22、全量 CT **1996/1996**、dialyzer 0、xref 365 不变）。此前：2026-11-27 **MQTT-SN 会话内被拒订阅崩溃修复 + DTLS 命名主体 ACL 覆盖**——所有 SUBSCRIBE 拒绝分支（ACL `deny`、非法 topic/QoS/filter）此前把 `suback/6` 返回的裸连接状态当作 gen_server 回调返回值，连接在拒绝瞬间崩溃、客户端收不到拒绝；现统一包成 `{noreply, …}`。补 `mqtt_sn_conn_SUITE:refused_subscribe_returns_a_code_and_keeps_the_session`（被拒订阅回非 0、随后 PINGREQ 仍答）与 `mqtt_sn_dtls_SUITE:named_principal_subscribe_and_publish_are_acl_gated`（DTLS 命名主体 `deny` 下订阅回非 0 且不注册、发布不投递；`allow` 正控投递）——会话内 ACL-deny 路径此前零协议级测试。`mqtt_sn_conn_SUITE` 29→30、`mqtt_sn_dtls_SUITE` 6→7、全量 CT **1994/1994**、dialyzer 0、xref 365 不变。此前：2026-11-27 **MQTT-SN 无会话 QoS −1 发布过 ACL**——会话less 的 fire-and-forget 发布是匿名发布，`deny` 姿态下此前直接落盘/推送、绕过 ACL；现走 `authorize(publish)` 丢弃 + inc `authz_failures`，与会话内 `not_authorized` 一致；`mqtt_sn_conn_SUITE` 23→24、全量 CT **1992/1992**、dialyzer 0、xref 365 不变。此前：2026-11-27 **发现面 ACL（CoAP）**——`/.well-known/core` 的 link-format 文档逐项过 `authorize(subscribe)`，retained 目的地在策略列表/`deny` 姿态下不再泄露被拒目的地（静态 `resources` 不过滤）；`coap_resource_SUITE` 14→16，全量 CT **1991/1991**、dialyzer 0、xref 365 不变。此前：2026-11-21 **当前口径校正**——§4.24 CoAP 用例数按 OTP 29.1.2 实测更正为**全局 121 例 / 全量 1579 例**（详见 §4.24「当前实测」）；此前：2026-11-20 §4.24 Block2 服务端分块收口（2026-11-17~18 **兼容性整改与边界推进**——§4.25〔AMQP / MQTT / MQTT-SN 标准整改、RQ-01 消费锚点、MQTT-SN DTLS〔§4.11 / `docs/security.md` §12.8〕〕与 §4.6 JetStream MVP）；此前：2026-11-16 **S11-C 互操作证据**——新增 [`test/protocol-compatibility/s11c/libcoap/`](../test/protocol-compatibility/s11c/libcoap/)：真实 **libcoap v4.3.5 `coap-client`** 打真实 DTLS-PSK 监听器，8/8 PASS（握手、GET/PUT/DELETE、CON/NON、Block1 分块上传、错 PSK、未知身份、明文被拒），据其修复两条 Block1 实现缺陷（§4.24.9.1）；CT **1373/1373、84 套件**（CoAP 六套 113 例），当时**Block2 未实现**已作为限制写进 §4.24.4。**后续（2026-11-20）**：服务端 Block2 分块落地（§4.24.4 更新），CT 1573/1573。此前一次：2026-11-16 **S11-C**——CoAP over **DTLS（PSK）** 落地（§4.24.8 新增）：cert-free PSK、身份即 principal/tenant、串行握手 + 会话/每主体双上限、关闭清理、诱饵密钥挡用户名枚举；`coaps` 进入 `credential_capable/0`，`require_auth` 分协议门控（`coap` 拒启 / `coaps` 需 DTLS）。CT **1372/1372、84 套件**（CoAP 六套 112 例，含 DTLS 14），容量报告落盘 [`benchmarks/2026-11-16-s11c-dtls-capacity.md`](benchmarks/2026-11-16-s11c-dtls-capacity.md)；**当时仍无 libcoap 真实客户端证据**（S11-C 明确单列推迟，随后已补齐）。此前一次：2026-11-15 **S11-B**——更新 §2 的 CoAP 行与 §4.24：CoAP Observe（RFC 7641）注册 / 通知 / 取消落地，listener 兼 notify pid、CON 通知 datagram 级重传（**不是 QoS 1**）、NON 至多一次、`Max-Age` 兜底；CT 96 例（CoAP 五套），**仍无 libcoap 真实客户端证据**，DTLS 留 S11-C。此前一次：2026-11-15 S11-A——新增 §4.24：CoAP（新 app `broker_proto_coap`；自写编解码、资源路径直映射 `broker_router` destination、CON 级 dedup + Block1 重组，CT 73 例）。再此前：2026-11-14——新增 §4.22：STUN / TURN（S10-C，独立 app `broker_ice`；手写编解码、长期凭据接同一张 `users` 表、CT 72 例，**仍无真实第三方客户端证据**）与 §4.23（S10 能力/限制清单）。2026-11-13 的 §4.21（S10-B 信令内核）与 §4.20（S10-A 连接层）保留为当时事实。再此前：2026-11-13——新增 §4.20：WebRTC 信令前端（S10-A，只有连接层；CT 45 例）。再此前：2026-11-11——新增 §4.12：MQTT over QUIC（S8-D，EMQX `emqtt` 1.16.1 真实客户端 8/8 + CT 17 例）。再此前：2026-11-10——§4.11 MQTT-SN 1.2（S8-C，`mqtt-sn-tools` 0.0.7 真实客户端 10/10 + CT 84 例）；再此前：§4.13 MQTT over WebSocket（S8-B，paho-mqtt 2.1.0 `transport="websockets"` 8/8 + CT 19 例）。§4/§4.1~§4.10 原文保留为当时事实
- **对应 Roadmap**：§7 S5 协议扩展、§9 S7 身份统一与事件绑定、§10 S8 三条 MQTT 传输（MQTT-SN / MQTT over QUIC / MQTT over WebSocket）、§11 S9 三协议 agent 前端、§12 S10 WebRTC 信令面与 ICE 面、§13 S11 CoAP 前端
- **对应 README**：11.1 协议兼容矩阵（验证维度）
- **S5 协议顺序**：MQTT → WebSocket → NATS → AMQP → Kafka → Pulsar

> **用例数口径**：本文件的表格里，标「S5 时点」「S3 时点」等字样的是**当时快照**，标「**N 例（当前）**」的是最近一次从 `all/0`（含 `groups/0` 展开）逐套件清点的当前值。**当前全量基线（S10-D 收尾，2026-11-14）是 `rebar3 ct` 1251/1251、79 个套件**（`apps/*/test/` 78 个 + `test/integration/s1_e2e_SUITE` 1 个）。**下一段「口径更正（2026-11-11）」里的 823/823 与 52 套件是 2026-11-11 的历史快照，保留原文不改**（S9 与 S10-A 之后已到 1108/71；逐阶段增量见 `progress.md` 顶部说明）。
> **口径更正（2026-11-11）**：S8-A/B/C 三个快照此前分别写作 711/731/815，**各自多算 9 例，套件数是对的**。多出来的 9 例正好等于 `ws_frame_SUITE` 的用例数：S8-A 把它迁去 `broker_ws` 之后，`_build/test/lib/broker_proto_ws/test/` 里还留着一份旧的 `.beam`，被 CT 一并拾走（残留已删除；此后全量一直是 823/823、52 套件）。按各阶段提交重新逐套件清点（`all/0` 含 `groups/0`，且与 HEAD 的 CT 日志逐套件核对一致）：673 → 702（+15 `ws_handshake_SUITE`、+4 `mqtt_tls_SUITE`、+10 `mqtt_transport_tcp_SUITE`）→ 722（+19 `mqtt_ws_conn_SUITE`、+1 `ws_conn_SUITE`）→ 806（+40/+21/+23 三个 SN 套件）→ 823（+13 `mqtt_quic_transport_SUITE`、+4 config 组）。**QUIC 的真实 QUIC 用例只在 `rebar3 as quic ct` 下展开**（默认 profile 无 quicer，该组不出现），所以默认全量里这个 app 只算 config 组（`mqtt_quic_listener_SUITE` 4 + `mqtt_quic_transport_SUITE` 13 = 17 例）；`rebar3 as quic ct` 下变成 10 + 13 = 23 例（listener 多出 6 例真实 QUIC），全量 823 − 17 + 23 = 829 即 **827 passed + 2 skipped**（`mqtt_quic_transport_SUITE` 的两个「quicer 缺失」用例在 quicer 在场时按设计 skip），零 FAILED。

> 本文件是 S5 每个协议兼容性测试的基线。S0.4 仅确定「用什么客户端 / 版本 / 语言」并验证其可获取（见 `spikes/s0_4_clients/REPORT.md`）。协议能力、端到端语义、CloudEvents Binding 由 S5 逐协议填充「支持状态」列。

---

## 0. 客户端与版本矩阵（基线）

| 协议 | S5 顺序 | 推荐客户端 | 语言 | 基线版本 | 验证 | 备注 |
|---|---|---|---|---|---|---|
| MQTT | 1 | Eclipse Paho / mosquitto_pub-sub | Python / CLI | paho-mqtt 2.x / mosquitto 2.1.2 | ✅（**T15 + S2-C**：10/10 用例；**2026-12-08 外部 conformance**：`test/conformance/mqtt/external/` 用 paho-mqtt 2.1.0 驱动 13 个契约 case，随 `rebar3 ct` 跑） | QoS0/1/2、Retain、Will 已实现并实测；MQTT 5.0 语义在 S2.5 补；逐条限制见本文 §4。外部套件用的是 Paho **客户端库**，不是官方 `paho.mqtt.testing` 脚本（离线不可达），不构成标准认证 |
| WebSocket | 2 | Python `websocket-client`（应用层帧为 Broker 自有 JSON/二进制） | Python | websocket-client 1.7.0 | ✅（**S5-WS：10/10 用例**） | 传输层用 `websocket-client`，应用层帧由 S5 设计，见 §4.5 |
| NATS | 3 | `nats.go` / `nats.js` | Go / JS | nats.go v1.48.0 | ✅（**S5-NATS：11/11 用例**） | core NATS：Pub/Sub、Queue Group、Request/Reply、wildcard、auth、HPUB/HMSG headers；JetStream MVP（Stream/托管发布/Pull Consumer/ACK），见 §4.6 |
| AMQP | 4 | Qpid Proton / amqp091 | Python / Java / Go | amqp091-go v1.10.0 / RabbitMQ Java client 5.38.0 | ✅（**S5-AMQP 基线 13/13；当前 23 用例 + 2026-12-08 官方 Java 客户端外部 10 例**：`test/conformance/amqp/external/`，随 `rebar3 ct` 跑） | AMQP 0-9-1 子集：direct/fanout/topic/headers exchange、queue 生命周期、publish/consume/ack/nack、publisher confirm、事务 publish/ack 缓冲、mandatory→basic.return、属性往返、vhost 隔离；见 §4.7。外部 Java 套件是**第二个独立客户端家族**，不是 OASIS 官方套件、不是认证 |
| Kafka | 5 | `kafka-clients` / `IBM/sarama` | Java / Go | kafka-clients 3.7.1；sarama v1.50.3 | ✅（**S5-Kafka：Java 12/12、外部 Go 套件 13/13；2026-12-13 两者在增量 Fetch 会话（K-15）下重跑仍全绿**） | Produce/Fetch/Metadata/ListOffsets、经典消费组、OffsetCommit/Fetch、RecordBatch v2（gzip）；事务请求回 48；幂等生产者去重（连接内）；单节点协调器、offset 持久化（`broker_storage` WAL，重启不丢；日志不压实）、Admin API（只读 `ListGroups`/`DescribeGroups`/`DescribeConfigs`；写类 `CreateTopics`/`DeleteTopics`/`CreatePartitions`/`DeleteGroups`/`AlterConfigs`），见 §4.8。外部套件是**第二个独立客户端家族**（sarama 客户端库），不是 `kafkatest`、不是认证 |
| Pulsar | 6 | **官方 Pulsar Java Client + `pulsar-client-go`** | Java / Go | pulsar-client 3.3.1；pulsar-client-go v0.17.0 | ✅（**S5-Pulsar：8/8 Java 用例；2026-12-08 外部 Go 套件 12/12**） | 官方 Java Client 实测：produce/consume、properties、key、batch、ack/redelivery、seek、unsubscribe、producer name；Go 客户端（`test/conformance/pulsar/external/`，随 `rebar3 ct`）：produce/consume、properties、key、10 条 batch、单条批封装解包、顺序、ack 不重投、重投计数、双订阅、producer name、seek 回放、压缩被拒；无 BookKeeper/事务/压缩/Key_Shared，见 §4.9 |
| MQTT over WebSocket | S8-B | `paho-mqtt`（`transport="websockets"`） | Python | paho-mqtt 2.1.0 | ✅（**S8-B：8/8 用例** +1 raw framing 探针单列） | 同一 `mqtt_conn_fsm`，RFC 6455 binary 帧；子协议 `mqtt`/`mqttv3.1`/`mqttv3.1.1` 硬门槛，见 §4.13 |
| MQTT-SN 1.2 | S8-C | `mqtt-sn-tools`（`mqtt-sn-pub`/`mqtt-sn-sub`） | C（CLI） | 0.0.7（pinned `a1dd870`） | ✅（**S8-C：10/10 用例**） | UDP 网关，不复用 `mqtt_conn_fsm`；工具无 QoS 2 / 无 Will / `PINGREQ` 不带 client id，见 §4.11 |
| MQTT over QUIC | S8-D | EMQX `emqtt`（`emqtt_quic`，ALPN `mqtt`） | Erlang | emqtt 1.16.1 + quicer 0.4.12 | ✅（**S8-D：8/8 用例**） | CN Draft 3 单流模式；`emqtt` 的 QUIC 是 EMQX 实验特性，无流级关闭 / 无 0-RTT / 无多流，见 §4.12 |

---

## 1. 每个协议须覆盖的验证维度（README 11.1）

S5 为每个协议交付「一份独立测试套件 + 能力矩阵的一行」。测试须覆盖：

1. **连接**：建立、断连恢复、连接中多命令交错
2. **认证**：认证失败路径；ACL 决策仅使用认证主体，未被信任的事件属性影响（README 10.1）
3. **语义与 ACK**：发布 / 订阅 / 消费语义与 ACK 契约一致
4. **CloudEvents Binding**：正反向映射测试；跨协议往返测试；转换损失项有明确清单（roadmap §7）
5. **流控与异常**：协议级流控、异常帧处理
6. **能力标记**：已支持 / 部分支持 / 计划支持

---

## 2. 能力矩阵（S5 完成态；S8-B 追加 MQTT over WebSocket 行，S8-C 追加 MQTT-SN 行，S8-D 追加 MQTT over QUIC 行，S9-D 追加 MCP 行，S9-F 追加 A2A 行，S10-A/B 追加 WebRTC 信令行，S10-C 追加 STUN/TURN 行，S10-D 更新这两行口径 + 追加 §4.23 能力/限制清单，S11-A 追加 CoAP 行，S11-B 更新 CoAP 行〔Observe〕，K-08 更新 Kafka 行〔逻辑 offset 索引〕，K-10 更新 Kafka 行〔日志保留删除 + `DeleteRecords` + `log_start_offset`〕，K-11 增量 1 更新 Kafka 行〔只读 Admin：`ListGroups`/`DescribeGroups`/`DescribeConfigs`〕，K-11 增量 2 更新 Kafka 行〔写类 Admin：`CreateTopics`/`DeleteTopics`/`CreatePartitions`/`DeleteGroups`/`AlterConfigs`〕，K-14 更新 Kafka 行〔消费 lag：明细查询 + 标量 gauge；ISR/under-replicated 因单副本不适用〕，K-17 更新 Kafka 行〔协调器分片〕）

每个协议一行，逐条能力与限制以对应 §4.x 为准。

| 协议 | 状态 | 支持的能力 | 已知限制 / 转换损失 | 证据路径 |
|---|---|---|---|---|
| MQTT | 已支持 | QoS0/1/2、Retain、Will、clean session/persistent session、离线追赶、**MQTT 3.1 / 3.1.1 / 5.0**（3.1 由 MQ-16 支持：`MQIsdp`/Level 3）；MQTT 5.0 子集（session expiry、message expiry、reason codes、properties、`$share/{group}/{filter}` Shared 订阅、**Topic Alias（MQ-04）**、**AUTH 增强认证（MQ-05）**、**Request Response Information（MQ-06）**、**Subscription Identifier 随投递下发（MQ-01）**、CONNACK 能力回填（MQ-07）） | 非 exactly-once：QoS2 跨崩溃仍为至少一次；in-flight 满只停投不背压；见 §4/§4.1/§4.2/§4.25 | `apps/broker_proto_mqtt/test/`、`test/protocol-compatibility/mqtt/` |
| WebSocket | 已支持 | RFC 6455 握手/掩码/分片/控制帧；自有应用帧 `connect`/`subscribe`/`publish`/`ack`/`unsubscribe`/`ping`/`disconnect` | v1 仅 QoS0/1；`shared` 订阅显式拒绝；应用层帧为 Broker 自有格式；见 §4.5 | `apps/broker_proto_ws/test/`、`test/protocol-compatibility/ws/` |
| MQTT over WebSocket | 已支持（S8-B） | RFC 6455 binary 帧承载标准 MQTT（3.1.1 / 5.0 与 1883 明文完全同一份 FSM）：QoS0/1/2、Retain、Will、持久会话、离线追赶、`mqtt`/`mqttv3.1`/`mqttv3.1.1` 子协议协商、任意 URL path、wss | 无 `permessage-deflate`；text 帧 → close 1003、超长帧 → close 1002；缺失/未知子协议 → HTTP 400；背压按帧（`arm_once` no-op）；见 §4.13 | `apps/broker_proto_mqtt_ws/test/`、`test/protocol-compatibility/mqtt_ws/` |
| MQTT-SN | 已支持（S8-C） | MQTT-SN 1.2 over UDP（默认 1884）：全部 27 种报文、QoS −1/0/1/2、Retain、Will（CONNECT 标记 → WILLTOPICREQ/WILLTOPIC/WILLMSGREQ/WILLMSG，含 `WILLTOPICUPD`/`WILLMSGUPD`；**Will Delay Interval** v1.2 §5.4.4：异常断连后延迟 N 秒再发、窗口内重连取消）、三种 TopicIdType（预定义 / 每客户端 normal 双向 REGISTER / 两字符 short）、休眠与 `PINGREQ(client_id)` 唤醒、SEARCHGW/ADVERTISE 网关发现、keepalive 1.5×/2× | 明文 UDP（`transport => udp`，默认）+ **DTLS-PSK（`transport => dtls`，SN-01 已落地：身份即认证，users 为空拒绝启动）**；QoS 0 在休眠期间丢弃；无串口桥 / 转发器（Forwarder Encapsulation）不实现；CONNECT 无凭据字段，`require_auth` 配 `mqtt_sn` 时拒绝启动；**ACL（`authorize/2`）**（2026-11-27）：会话内发布/订阅判定 + 无会话 QoS −1 发布同样过 ACL（`deny` 姿态丢弃）；明文 UDP 仅 `deny` 姿态拒匿名 datagram、DTLS（SN-01）身份即 principal 真正生效（见 §4.11）；CONNECT 无凭据字段，`require_auth` 配 `mqtt_sn` 时拒绝启动；延迟 Will 不跨 broker 重启、扫描秒级精度（见 §4.11、`docs/security.md` §2.2） | `apps/broker_proto_mqtt_sn/test/`、`test/protocol-compatibility/mqtt_sn/` |
| MQTT over QUIC | 已支持（S8-D） | MQTT over QUIC（OASIS TC《Single Stream Mode》CN Draft 3）over UDP（默认 14567）：同一份 `mqtt_conn_fsm`，因此 QoS0/1/2、Retain、Will、持久会话、MQTT 5.0 properties 与 1883 完全一致；ALPN 固定 `mqtt`；一条客户端发起的双向流承载整条 MQTT 连接；流关闭 ≠ 连接关闭（同连接新流 = 新会话）；强制 TLS 1.3 | 无 0-RTT early data；无多流（EMQX 私有扩展）；无运行期流信用补充（`max_streams_per_conn` 建连时给足）；默认不监听（无证书即拒绝启动）；只有 `rebar3 as quic` 构建才带 NIF；见 §4.12 | `apps/broker_proto_mqtt_quic/test/`、`test/protocol-compatibility/mqtt_quic/` |
| NATS | 已支持 | core NATS：PUB/SUB/UNSUB、subject wildcard（`*`/`>`）、Queue Group、Request/Reply、INFO/CONNECT/PING/PONG、auth、HPUB/HMSG headers（`ce-*`）；JetStream MVP：Stream CRUD/托管发布 PubAck/Durable Pull Consumer/`MSG.NEXT` 拉取/`+ACK`/`-NAK` 重投/元数据持久化（见 §4.6） | push 消费者、Dedup、`STREAM.MSG.GET/DIRECT`、KV/Object Store、镜像/源等不在 MVP（见 §4.6 边界）；无集群路由 | `apps/broker_proto_nats/test/`、`test/protocol-compatibility/nats/` |
| AMQP | 支持子集 | AMQP 0-9-1：direct/fanout/topic/headers exchange 与 durable/internal/auto-delete 标志等价性、exchange if-unused、queue declare/bind/purge/delete 与 durable/exclusive/auto-delete 标志、跨连接消费者计数、consume exclusive、queue if-unused/if-empty 与删除取消通知、consume/basic.get、publish、ack/nack、basic properties 全量往返、publisher confirm、事务 publish/ack 缓冲与 commit/rollback、mandatory→basic.return、no-local、vhost 隔离、ACL 与队列租户隔离、协议错误可见（540/503/406/404） | 无跨队列原子事务或崩溃可恢复事务日志；无 AMQP 1.0；拓扑瞬态；vhost 白名单外的连接以 530 拒绝，默认 vhost 的 `vh/` 队列名前缀保留；`queue.delete` 不删除底层 WAL 记录（RQ-12）；见 §4.7 | `apps/broker_proto_amqp/test/`、`test/protocol-compatibility/amqp/` |
| Kafka | 支持子集 | ApiVersions 广告 `{Key, Min, Max}` 诚实区间：Produce 7–8 / Fetch 11 / ListOffsets 5 / Metadata 7–8 / OffsetCommit 7 / OffsetFetch 5 / FindCoordinator 2 / JoinGroup 5 / Heartbeat 3 / LeaveGroup 2–3 / SyncGroup 3 / InitProducerId 0 / DeleteRecords 2 / ListGroups 2 / DescribeGroups 4 / DescribeConfigs 1 / CreateTopics 0 / DeleteTopics 0 / CreatePartitions 0 / DeleteGroups 0 / AlterConfigs 0；RecordBatch v2（gzip）；经典消费组；destination 相对共享逻辑 offset + 读侧租户过滤与消费 ACL；逻辑 offset 索引（Fetch/Produce base/ListOffsets latest 不随总量线性劣化）；group/offset 状态按租户隔离；Admin（只读：组内省 + 配置查询；写类：`CreateTopics`/`DeleteTopics`/`CreatePartitions`/`DeleteGroups`/`AlterConfigs`）、`isolation.level`（Fetch 按级别填 LSO/aborted：read_committed=HW+空 aborted、read_uncommitted=-1+null；无事务故数据一致）、消费 lag（`kafka_group:lag/3` 按 `{Topic, Partition}` 出 `committed/high/lag` 明细 + 单键 gauge `kafka_consumer_lag_max` 报全节点最坏值）、**增量 Fetch 会话（K-15，KIP-227）**：每连接一会话 + epoch 协商 + `FETCH_SESSION_ID_NOT_FOUND(70)`/`INVALID_FETCH_SESSION_EPOCH(71)` 复位 + 上限降级、应答始终全量会话分区、**协调器分片（K-17）**：`kafka_group` 门面 + N 个 `kafka_group_shard` 按 `phash2({Tenant,Group},N)` 分片，按组操作异步转发（被 park 的 join park 在分片上、不卡其它组），位移日志门面独占打开/回放/切片下发 | 协调器只在本节点内分片（无跨节点协调）、offset 持久化但不压实（`__consumer_offsets` 式的私有 WAL，重启不丢）、仅 gzip 压缩、事务回 48、幂等去重仅在同一连接内有效（重连后按新 epoch 重新计）、`isolation.level` 两级别数据等价（差异只在 LSO 与 aborted 字段）/写类 Admin：CreateTopics 为目录注册非存储分配、DeleteTopics 幂等不删物理数据、CreatePartitions 扩 topic 视图不增物理分区、DeleteGroups 追加 tombstone、每 topic `retention.ms` 覆盖（仅全局 `retention_ms > 0` 时生效）、ListGroups v2 线上无组状态字段、组状态只有 `Empty`/`Stable`、DescribeConfigs 为静态 broker 配置（Broker/BrokerLogger 回 42）、消费 lag 指标面只有全节点最坏值（分组明细走查询 API，ADR-016 禁高基数标签）、ISR/under-replicated 因单副本（replication factor=1）永久不适用、逻辑 offset 索引为内存态（重启重建、时间戳仍线性）；共享水位/活动信息不隔离；见 §4.8 | `apps/broker_proto_kafka/test/`、`test/protocol-compatibility/kafka/`、`test/conformance/kafka/external/`（sarama 13 例） |
| Pulsar | 支持子集 | 官方 Java Client 路径：Connect、Lookup、PartitionedMetadata、Producer、Send（单条+batch）、Subscribe、Flow、Ack、NegativeAck、Seek、Unsubscribe、Ping、GetLastMessageId；properties/key/event_time/sequence_id；producer 序列号去重与 receipt 重放；handshake/idle/ACK timeout；CONNECT 凭据（`token` / SASL PLAIN，走统一身份表）；租户私有订阅注册表 + 读侧租户过滤与消费 ACL | 无 BookKeeper/ledger（ADR-006）、无事务/压缩/Key_Shared/schema；压缩与 Key_Shared 显式返回 `UnsupportedVersionError`；TLS 由 S6 统一覆盖；订阅游标与 producer 去重状态内存态；未配 `require_auth` 时匿名连接按部署默认租户运行、全部写入分区 0；见 §4.9 | `apps/broker_proto_pulsar/test/`、`test/protocol-compatibility/pulsar/`、`test/conformance/pulsar/external/`（`pulsar-client-go` 12 例，含 seek 回放） |
| A2A（1.0.0 JSON-RPC + SSE） | 支持子集（S9-A~S9-C，**Broker 作网关**） | JSON-RPC 2.0 传输绑定：`SendMessage`（含 `task_auto_complete` 内建 echo 执行器）、`GetTask`、`ListTasks`、`message/send` 别名；Task 状态机（SUBMITTED→WORKING→COMPLETED / FAILED / CANCELED / REJECTED / INPUT_REQUIRED）+ 事件溯源 + boot 全量重放（无 checkpoint）；Agent Card 发现（`/.well-known/agent-card.json`、`/agents/<id>`，按 tenant 隔离）；SSE 任务事件流（ack-first + 增量 + 优雅关流）；出站 Push Notification（HMAC-SHA256 签名 + SSRF 防护 + 防重放 + DLQ） | 单节点（跨节点 Task 访问无重定向/代理）；全量重放是可扩展性上界；无 JWT/JWKS/OAuth AS（`securitySchemes` 只声明外部 scheme，card 无签名，push 密钥在 env 非 KMS）；失败路径计数器未加（S9-F 定稿不加，见 `docs/security.md` §12.1 第 17 条）；`/agents` 是项目私有接口；默认 `listeners => []`；见 §4.14/§4.15/§4.16/§4.19 | `apps/broker_proto_a2a/test/`、`test/protocol-compatibility/a2a/`（S9-F 官方 SDK 证据在 `test/protocol-compatibility/s9f/a2a/`） |
| MCP（Streamable HTTP + stdio） | 支持子集（S9-D，**Broker 作网关**） | MCP `2026-07-28`：无状态逐请求（无 `initialize`/会话/`Mcp-Session-Id`）；`server/discover` 本地回答；`subscriptions/listen` 长活流（ack-first + 通知 + 心跳 + 优雅关流）；`tools`/`resources`/`prompts`/`completions` 原语**透传**到 `$mcp/<method>` 并取回结果（含 `notifications/progress`）；POST 单端点 `application/json`/`text/event-stream`；stdio 前端（newline 成帧、子进程订阅、`notifications/cancelled`）；HTTP 头门禁 `Origin`/`Accept`/`MCP-Protocol-Version`/`Mcp-Method`/`Mcp-Name` | 不解释/不执行工具语义（R-B1）、无 `sampling`/`elicitation`（-32601）、无 GET 流/`Last-Event-ID`/会话续传、无 `Mcp-Param-*` 强制校验、SSE 无 pending-bytes 上限、stdio 不做认证（进程即凭据）且 stdout 纯净性由部署 logger 配置保证、跨节点 reply 不支持；见 §4.17 | `apps/broker_proto_mcp/test/`、`test/protocol-compatibility/mcp/`（S9-F 官方 SDK 证据在 `test/protocol-compatibility/s9f/mcp/`） |
| ACP（v1，stdio） | 支持子集（S9-E，**Broker 作 Client**） | ACP v1：Broker 作 **Client**、agent 是本地子进程；`initialize`/`session/new`/`session/prompt` 由 Broker 主动发起；`session/request_permission` 是唯一实现的 Client 回调（默认拒绝 + allowlist + 超时 + 每次审计）；`session/cancel` 转发；`session/update` 折叠为 turn 投影写 `$acp/session/<id>`（含 `stopReason`）；prompt 经 `$acp/in/<agent>` 异步回读；`protocolVersion` 只接受 1 | **仅 stdio**（无 HTTP/WS listener、无 `listeners`）、无远程建连、无 `session/load`/`resume`/`list`/`authenticate`、`fs/*`/`terminal/*`/`elicitation/*` 全回 `-32601`（保持会话）、`clientCapabilities={}`、stdio 不做认证（进程即凭据）、跨节点 reply 不支持；见 §4.18 | `apps/broker_proto_acp/test/`、`test/protocol-compatibility/acp/`（S9-F 官方 SDK 证据在 `test/protocol-compatibility/s9f/acp/`） |
| WebRTC 信令（WSS） | **连接层 + 信令内核已支持**（S10-A + S10-B；ICE/STUN/TURN 见下一行） | RFC 6455 over TLS（wss）/明文仅回环；子协议 `webrtc.v1` 强制；路径 `/websocket/<room>` 绑定房间；Upgrade 请求头读取在 TCP/TLS 握手与 `set_active` 成功后启动一次 `handshake_read_timeout_ms`（默认 5000 ms）总窗口，部分字节不续期；认证窗口 `auth_timeout_ms`（超时 close **1008**）；空闲窗口 `idle_timeout_ms`（超时 close **1001**，`infinity` 可关）；帧上限 `max_frame_bytes`（超限 close **1009**）；文本 `ping`→`pong` 与原生 opcode 9→10 并存；binary → close **1003**；分片重组 + close 回显；认证 = JSON `{"event":"authenticate",...}` → `broker_security:authenticate_conn/1`（同一张 `users` 表）；`peer_id` 服务端铸造；**五类事件** `authenticated`/`unauthorized`/`invalid_message`/`joined`/`left`；`to` 进程直投（原报文 + `from`、保留 `to`）；房间隔离；ACL（`broker_security:authorize/2`） | **首期 1:1**：`max_peers_per_room` 默认 2，超额 close 1008；**ACL 只能整房间允许/拒绝**（join 与 relay 共用主体）；`peer_id` 仅本次连接有效；未知/跨房间 `to` 同形为 `invalid_message`（不做存在性预言机）；**无 JSON 深度专项防御也不需要**（`json:decode` 不栈溢出，帧大小由 `max_frame_bytes` 兜底）；Upgrade 读超时直接关底层 socket，不发送 HTTP 错误或 WebSocket close 帧；self-loop 回环投递一次（良性）；**结构化脱敏日志**（`room`/`peer_id`/`bytes`，永不记 `data`）；**aiortc 第三方证据**（非浏览器）；**不写 `broker_metrics`**（冻结键集）；**容量见 D.6 报告**（[`docs/benchmarks/2026-11-14-s10-capacity.md`](benchmarks/2026-11-14-s10-capacity.md)）；默认 `listeners => []`；见 §4.20、§4.21、§4.23 与 `docs/security.md` §12.2 | `apps/broker_proto_webrtc/test/`（S10-A 45 + S10-B 61 = 106，另 S10-D D.3 加 6〔`webrtc_route` +3、`webrtc_conn` +3〕+ D.4 加 1〔`webrtc_route` 日志脱敏〕= 113；S10-D 第三方证据在 `test/protocol-compatibility/s10/`） |
| STUN / TURN（UDP） | **已支持**（S10-C；STUN + TURN over UDP，独立 app `broker_ice`，出厂 `enabled => false`） | STUN Binding（RFC 8489）：`XOR-MAPPED-ADDRESS`、`MESSAGE-INTEGRITY`（SHA-1 长期凭据）、`ERROR-CODE`、`FINGERPRINT`、`UNKNOWN-ATTRIBUTES`/420；TURN over UDP（RFC 5766）：`Allocate` / `Refresh` / `CreatePermission` / `ChannelBind` / `ChannelData` / `Send` / `Data`；每 allocation 一进程；relay 端口从 `relay_port_range` 环绕分配；长期凭据 = `MD5(user ":" realm ":" password)`，与信令**共用同一张 `users` 表**（`broker_security:long_term_key/2`），ACL 走 `authorize/2`（`turn_*` action）；channel number 闭区间 `0x4000-0x7FFF`（已钉边界） | **只 UDP**：`REQUESTED-TRANSPORT ≠ 17` → **442**；TURN over TCP / 5349/TLS / DTLS **不做**；**无 IPv6**（`turn_ip` 非 IPv4 → 启动失败）；无 ICE-lite、无候选配对（本 app 不是 ICE agent）；单节点语义（无跨节点 allocation）；无速率限制（只有 `max_allocations` / `max_permissions` / `max_channels`）；**不写 `broker_metrics`**（ADR-016 冻结键集）；链路无加密（`MESSAGE-INTEGRITY` 只保完整性）；畸形 LIFETIME（非 4 字节）→ 400 且 allocation 存活（健壮性探针）；**aiortc 第三方 TURN 证据**（非浏览器）；**容量见 D.6 报告**；默认 `enabled => false`；见 §4.22、§4.23 与 `docs/security.md` §12.3 | `apps/broker_ice/test/`（CT **76 例** = `stun_codec_SUITE` 22 + `turn_auth_SUITE` 16 + `stun_server_SUITE` 13 + `turn_allocation_SUITE` 25（S10-C 22 + D.3 加 2 + D.6 relay 多帧回归 1），全部真实 UDP socket 且 `port => 0`；对手方是手写字节的 `ice_test_client` + aiortc） |
| CoAP（UDP / DTLS / OSCORE） | **已支持（S11-A：GET/PUT/POST/DELETE + `/.well-known/core`；S11-B：Observe；S11-C：DTLS-PSK〔`coaps`〕；S11-D：DTLS 证书/mTLS〔`coaps` 复用 `broker_security_tls` 证书〕；S11-E：OSCORE〔RFC 8613，端到端保护，可单独或叠在 DTLS 上〕；出厂 `enabled => false` 零 socket）** | RFC 7252 over UDP（默认 5683，CT 用 `port => 0`）：4 字节头 + TKL 0-8 + 全部 option 的 delta/length 两种扩展编码 + payload marker；报文类型 CON/NON/ACK/RST；方法 GET/PUT/POST/DELETE；CON 请求回 piggybacked ACK（回显 Message ID 与 token），NON 请求回 separate NON 响应；CON 去重（同 `{IP,Port,Id}` 在 `dedup_window_ms` 内重发缓存 ACK、不重复执行）；资源路径**直接**是 `broker_router` destination（`a/b/c`，不新开 `$coap/` 命名空间）；PUT=retain+2.04、POST=不 retain+2.01、GET 只读 retained、DELETE 幂等；CoRE Link Format 的 `/.well-known/core` 列出**经 `subscribe` ACL 过滤后的** retained 目的地 + 静态 `resources`（2026-11-27：发现面不再绕过 ACL——见下）；Block1 重组（RFC 7959，2.31 Continue 回**收到的**块号 / 4.13 / 4.08；流键优先 `Request-Tag`〔RFC 9175 §3.1〕、缺省 token）；每端点令牌桶 + `max_endpoints` 上限 + `max_message_bytes` 上限；**Observe（RFC 7641，S11-B）**：`Observe=0` 注册 → piggybacked 2.05 带 `Observe:0` + 当前表示，内核 publish 命中 destination 即发通知（序列 +1，2^24 回绕）；`Observe=1` 注销、空 RST 注销；**CON 通知 = datagram 级重传**（`ACK_TIMEOUT` × `MAX_RETX` 上界、**不落盘、不是 QoS 1**）、**NON 通知 = 至多一次**；空 ACK/RST（TKL=0，无 token）按 **Message ID** 关联；NSTART=1（同关系新通知替换未确认旧通知）；`Max-Age` 作为非确认兜底窗口（按关系、钳制在 `[1 s, observe_max_age_s]`）；`max_observes` 上限；`broker_metrics` 只 inc 既有键（`bytes_in` / `frame_decode_errors` / `protocol_errors`）；**DTLS（S11-C/D，`transport => dtls`，默认 `coaps` 5684）**：RFC 7252 + DTLS 1.2。凭据模式按配置**自动分叉**（S11-D）：`broker_security.tls` 配了服务器证书即走 **cert/mTLS**（复用与 MQTT/WSS **同一份** `certfile`/`keyfile`/`cacertfile`，套件限于 DTLS 1.2 的 ECDHE+AEAD），否则走 **PSK**（PSK 套件 `aes_*_gcm`/`aes_*_ccm`(+`_8`)、`verify_none`、cert-free）；`broker_security.coaps.credential_mode => auto | psk | cert`（默认 `auto`）可显式钉死。cert 模式下已验证客户端证书的 **subject CN** 作为 username 查同一张 `users` 表（`principal` = CN、`tenant` = `tenant_id(CN)`），`verify_peer`+`fail_if_no_peer_cert` 控制是否强制 mTLS，`verify_none` 为**加密-only**（无客户端身份、`principal = undefined`、ACL 无法拒绝，与明文 UDP 同口径）；**不默认自签**，生产走既有 CA 链。PSK = `SHA-256("unifiedmq-coaps-psk" ‖0‖ Identity ‖0‖ Realm ‖0‖ Password)`，服务端派生不落口令（新导出 `broker_security:psk_for_identity/1`，realm 在 `broker_security.coaps`，缺省 `unifiedmq`）；握手成功后 `principal` = PSK identity、`tenant` 取自同一张 `users` 表，**ACL（`authorize/2`）因此真正生效**（`acl_denies_on_dtls` / `tenant_isolation_on_dtls` 钉住）；**串行握手**（一个 acceptor 进程，身份在 `user_lookup_fun` 同步回调里观察、并发会串身份）+ 会话数与**每主体**会话数双上限（`max_dtls_sessions` / `dtls_max_sessions_per_principal`）；未知身份回**诱饵密钥**（不发 TLS alert——两者时延/错误形态可区分会构成用户名枚举 oracle，设计 §4.4）；关闭时六张表（`peers`/`socks`/`idents`/`principal_sessions`/`observes`/`pending`）归零；**OSCORE（S11-E，RFC 8613，逐 listener `oscore => disabled|optional|required`）**：AEAD 端到端保护（AES-CCM-16-64-128）+ 发送方 ID / Partial IV 编解码 + `master_secret`/`master_salt` 的 HKDF 派生 + 单进程重放窗口（`high`+位图，RFC 8613 §7.4）+ 窗口持久化（temp-file/fsync/rename）+ 管线（解码 → 解保护〔先认证〕→ 重放窗口 → 资源层 → 保护回包）；`disabled` 对 option 9 回 4.02、`required` 拒绝一切明文（含 `/.well-known/core`），与 DTLS **正交可叠加**。 | **明文 UDP listener 仍无身份**：DTLS 只在 `transport => dtls` 的 listener 上；`transport => udp` 的 listener `principal` 仍恒 `undefined`、ACL 无法拒绝一条 datagram（两者可同进程共存，明文 listener 不会因此升级）。**DTLS 不配证书时仍是 cert-free PSK**（S11-C 行为不变）：无服务器证书、无 mTLS；~~无 OSCORE~~（**2026-12-02 S11-E 已交付**，见本行能力列与 §4.24.11）、**无 DTLS 会话恢复 / 重放窗口外的会话票据**；每个 `coaps` listener 一份 realm，per-identity PSK 由同一张 `users` 表派生；cert 模式下「证书 CN 不在 `users` 表」即 `unknown_principal` 拒绝而非静默放行。**串行握手**：同时上线的设备必须错峰（实测同时 32 个仅 5 个在 20 s 内成功、错开 150 ms 则 32/32，见容量报告 §3.5；**cert 模式同样串行**），这是身份归属的决定性代价；**Observe 无跨节点 / 崩溃恢复**（观察关系与 `pending` 都在 listener 进程内存里，重启即空）；**通知不是 QoS 1**（CON 只有 datagram 级重传上限，NON 至多一次，两者都**不保证**送达）；**Block2 服务端分块（RFC 7959 §3，2026-11-20 落地）**：GET 带 `block2` 选项时按客户端请求块大小切片回送（末块 `More=false`），不带则整条单数据报（零回归）；**无跨块缓存 / 无 Observe 通知分块**；**无 multicast、无 CoAP over TCP/WebSocket**（RFC 8323 非目标）；**Block1 已按 RFC 7959 校正并通过 libcoap 实测**（`draft-ietf-core-block-18` 的编号对齐说法不再成立，见 §4.24.9.1）；无 `If-Match`/`ETag` 条件请求、~~无 OSCORE~~（**2026-12-02 S11-E 已交付，见 §4.24.11**）；**OSCORE v1 不叠加 Observe/Block-wise**（`required` 无通知、>单数据报表示不可分块读）、不叠加 group OSCORE / Echo / OSCORE over TCP、非 AES-CCM 算法不做；畸形报文静默丢弃（UDP 上回错误只会放大攻击面）；见 §4.24 | `apps/broker_proto_coap/test/`（CT **200 例** = `coap_codec_SUITE` 52 + `coap_resource_SUITE` 22 + `coap_observe_SUITE` 10 + `coap_listener_SUITE` 23 + `coap_app_SUITE` 9 + `coap_dtls_SUITE` 17 + `coap_dtls_cert_SUITE` 8 + `coap_block2_SUITE` 5 + `coap_oscore_SUITE` 19 + `coap_oscore_replay_SUITE` 21 + `coap_oscore_listener_SUITE` 14）。DTLS 用例使用**真实客户端**：PSK 例走 Erlang `ssl` + `user_lookup_fun`（与容量 bench 同一条路径）打真实 `ssl:listen`；cert 例走**真实 DTLS 1.2 双向证书**（openssl 临时 CA/服务端/客户端，显式 SAN/EKU 扩展文件，客户端 `verify_peer`+SNI 校验服务端），覆盖接受/无证书拒/未知 CN 拒/ACL allow-deny/租户隔离/`verify_none` 加密-only/PSK 回退；OSCORE 例逐字节比对 RFC 8613 附录 C.1–C.7 向量，并覆盖窗口/持久化/管线/身份/门控；**另加外部证据：`test/protocol-compatibility/s11c/libcoap/` 用 libcoap v4.3.5 `coap-client` 打 PSK 8/8 PASS；`test/protocol-compatibility/s11d/libcoap/` 用同一个 `coap-client` 打 cert/mTLS 7/7 PASS（含未被 `users` 收录的 CN、无客户端证书、异 CA 三个负例，均断言服务端 `unknown_principal` 日志而非只看客户端超时）；`test/protocol-compatibility/s11e/libcoap/` 用同一版本、`-DENABLE_OSCORE=ON` 构建的 `coap-client` 打 OSCORE **8/8 PASS**（`-E` conf 走真实 OSCORE 会话，含重放拒绝与明文被拒）**；`coap_codec`/`coap_observe` 是纯函数，`coap_resource` 打真实 retain/queue/event 内核，`coap_listener` 用真实 UDP socket 且 `port => 0`，`coap_app` 是 app 启动姿态（零 socket、`require_auth` 门控与负控）） |

| SL651-2014（水文遥测，S13-A 模板） | **已支持（只收上行；TCP HEX + ASCII 两种编码；M1/M2/M3；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `sl651_codec` 解码 `SOH 7E7E`（HEX）或单字节 `0x01`（ASCII）+ 中心站 1 + 遥测站 5 + 密码 2 + 功能码 1 + 标识及长度 2（高 4 位方向：上行 0/下行 8，低 12 位正文长度）+ `STX 02`（M1/M2/M4）或 `SYN 16`（M3，后跟总包数 12 位 + 包序号 12 位 = 3 字节）+ 正文 + 结束符（ETX 03/ETB 17/EOT 04/ACK 06/NAK 15/ENQ 05/ESC 1B）+ CRC16（MODBUS init `0xFFFF` poly `0xA001`，覆盖除末 2 字节外整帧，大端）；ASCII 模式每字节写成两个十六进制字符、CRC 覆盖原始 ASCII 字节；`sl651_frame` 处理粘包/拆包/噪声重同步与缓冲上限；`sl651_reassembly` 有界 M3 多包按 `{中心站,遥测站,功能码}` 重组；只发布 `direction => up` 的完整报（ETX）或重组完成的 M3，destination = `sl651/<station-hex>/<function-hex>`，走与 `coap_resource` **同一** publish 缝隙（`broker_event:apply_policy/2` → `broker_queue:append/3` → `broker_subscription:dispatch/2`），原始正文进 payload、解析头进 `proto_meta`（**不含密码**）；连接内回确认：ETB→ACK、完整 ETX→EOT（`confirm_uplink` 可关）、M3 缺包→NAK；凭据 2 字节密码不是身份，`require_auth` 命名 `sl651` 时拒绝启动 | **仅上行**（下行/M4 查询/控制未做）；**不做业务层解析**（元素字典/告警/单位换算在平台侧）；M3 重组是单连接内状态（跨连接/跨节点不共享）；明文 TCP、无 ACL 身份（依赖网络隔离 + `broker_security` 全局姿态）；TCP 坏帧丢弃后从下一起始符重扫，无法区分「坏帧」与「噪声里的伪起始符」；见 ADR-039 与 §4.27 | `apps/broker_proto_sl651/test/`（CT 6 套件：app/codec/frame/reassembly/publish/listener） |
| HJ 212-2017（污染源在线监控，S13-B P1） | **已支持（只收上行；TCP 全 ASCII 文本帧；逐帧独立发布；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `hj212_codec` 解码 `##` + 4 位十进制数据段长度 + 数据段 + 4 位大写十六进制 CRC16/IBM（init `0xFFFF` poly `0xA001`，覆盖整个数据段）+ `\r\n`；数据段 `QN/ST/CN/PW/MN/Flag/[PNUM;PNO;]CP=&&数据区&&`，数据区 `;` 分隔不同项目、`,` 分隔同项目多值（有序、保留重复键）；`Flag` 位 `A=1`（应答）、`D=2`（带 PNUM/PNO）、`V0=4`（2017 版，0=2005）；`hj212_frame` 处理粘包/拆包/噪声重同步与缓冲上限（`max_frame_bytes`/`max_buffer_bytes`）；**逐帧独立发布，不做字节级重组**（`D` 位只标记记录分组，附录 C.49/C.50 每包都是完整记录）；destination = `hj212/<MN>/<CN>`，走与 `coap_resource` **同一** publish 缝隙，`payload` = 原始数据段（不含 `##`/长度/CRC/CRLF）、`proto_meta` 含 `QN/ST/CN/MN/Flag/flags/PNUM/PNO/DataTime/CRC/段长`（**不含 PW**）；`Flag` 的 `A` 位置位且非应答命令（`9011-9014`）时连接内回 `CN=9014;Flag=4;CP=&&&&`（逐字节比对）；凭据 `PW` 不是身份，`require_auth` 命名 `hj212` 时拒绝启动 | **仅上行**（下行命令与业务解析未做）；**不做字节级重组**（`PNUM/PNO` 仅进 meta，排序在平台侧）；明文 TCP、无 ACL 身份；TCP 坏帧丢弃后从下一 `##` 重扫，无法区分「坏帧」与「噪声里的伪 `##`」；规范示例 CRC 有勘误，以算法自洽向量为准；见 ADR-040 与 §4.28 | `apps/broker_proto_hj212/test/`（CT 5 套件，共 36 例：app/codec/frame/publish/listener） |
| DL/T 376.1（用电信息采集，S13 P2） | **已支持（只收上行；TCP 二进制定界帧；逐帧独立发布；不做 AFN 业务与协议确认；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `dlt376_codec` 解码 `68` + 长度域 4 字节（两组相同 2 字节小端 `L16`，`FLen = L16 bsr 2`，低 2 位 `length_flags`）+ `68` + 控制域 1 + 地址域 `A1`(2 BE) + `A2`(2 BE) + `A3`(1) + 用户数据 `FLen-6` + 算术校验和 1（控制域到用户数据末模 256，含 5 字节地址）+ `16`；`UserData` 首两字节按结构位置读作 `afn`/`seq`，其余不透明；`dlt376_frame` 处理粘包/拆包/噪声重同步与缓冲上限（`max_frame_bytes` 16391 / `max_buffer_bytes` 65536）；destination = `dlt376/<addr-hex>`（5 字节地址大写十六进制），走与 `coap_resource` **同一** publish 缝隙，`payload` = 原始 `userData`、`proto_meta` 含 `control/a1/a2/a3/address/afn/seq/length/length_flags/checksum`；**不回任何确认**（376.1 确认属 AFN 应用层，超出上行落地范围）；凭据 5 字节地址不是身份，`require_auth` 命名 `dlt376` 时拒绝启动 | **仅上行**（下行命令与 AFN 业务解析未做）；**不做协议确认**（终端若要求应用层确认需平台侧另实现）；明文 TCP、无 ACL 身份；TCP 坏帧丢弃后从下一 `68` 重扫，无法区分「坏帧」与「噪声里的伪 `68`」；长度域解释以 `go3761` 源码与真实样例为准，遇终端变体需抓包复核；见 ADR-041 与 §4.29 | `apps/broker_proto_dlt376/test/`（CT 5 套件，共 30 例：app/codec/frame/publish/listener） |
| DL/T 645-2007（电能表，S13 P3，**仅 TCP**） | **已支持（只收上行；TCP 二进制转义帧；逐帧独立发布；不做任何应答；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `dlt645_codec` 解码 `[前导 FE*]` + `68` + 地址域 6（BCD，低字节先发）+ `68` + 控制码 1 + 数据长度 1 + 数据域（线上每字节 `+0x33`，解码 `-0x33`）+ 算术校验和 1（第一个 `68` 到数据域末模 256，含地址/第二 `68`/控制/长度/编码数据，**不含前导**）+ `16`；`dlt645_frame` 处理粘包/拆包/噪声/前导重同步与缓冲上限（`max_frame_bytes` 267 / `max_buffer_bytes` 65536）；destination = `dlt645/<addr-bcd-hex>`（显示序 6 字节地址大写十六进制），走与 `coap_resource` **同一** publish 缝隙，`payload` = 解码后的数据域、`proto_meta` 含 `addr/addr_bcd/control/func_code/is_response/abnormal/data_len/checksum/preamble_len`；**不回任何字节**（主从问答的协议侧留给平台）；凭据 6 字节地址不是身份，`require_auth` 命名 `dlt645` 时拒绝启动 | **仅 TCP**（串口 RTU 主/从全部排除）；**仅上行**（不充当主站发请求、也不回响应）；明文 TCP、无 ACL 身份；TCP 坏帧丢弃后从下一 `68` 重扫，无法区分「坏帧」与「噪声里的伪 `68`」；流式路径不保留前导计数；见 ADR-042 与 §4.30 | `apps/broker_proto_dlt645/test/`（CT 5 套件，共 32 例：app/codec/frame/publish/listener） |
| JT/T 808（车联网，S13 P4） | **已支持（只收上行；TCP `0x7E` 定界 + 转义 + XOR；分包重组；逐消息独立发布；不回任何字节；不做主动安全业务；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `jt808_codec` 解码 `7E` + MsgID 2（BE）+ 消息体属性 2（BE）+ `[版本 1 = 0x01 + 手机号 10（BCD）]` 或 `手机号 6（BCD）` + 流水号 2（BE）+ `[总包数 2 | 包序号 2]`（分包项共 4 字节，无 pkg id）+ 消息体（BodyLen）+ XOR 校验 1 + `7E`；正文 `7D 01`→`7D`、`7D 02`→`7E` 转义还原（裸 `7E` 只在边界）；消息体属性低 10 位（`0x03FF`）= BodyLen、bit13（`0x2000`）= 分包、bit14（`0x4000`）= 2019 版、bit10（`0x0400`）= RSA；头长（不含 CS/定界）2013 不分包 12 / 2013 分包 16 / 2019 不分包 17 / 2019 分包 21；`jt808_frame` 处理粘包/拆包/噪声重同步与缓冲上限（`max_frame_bytes` 8192 / `max_buffer_bytes` 65536）；`jt808_reassembly` 按 `{手机号,消息ID,流水号}` 有界重组分包、集齐后清分包位并拼接消息体；destination = `jt808/<phone-hex>/<msg-id-hex>`（手机号原始字节大写十六进制 + 4 位消息 ID 十六进制），走与 `coap_resource` **同一** publish 缝隙，`payload` = 原始消息体（不含帧头/属性/手机号/流水号/分包项/校验/定界）、`proto_meta` 含 `phone/phone_hex/msg_id/msg_id_name/version2019/seq/has_pkg/pkg_total/pkg_seq/pkg_pieces/body_attr/body_len/checksum/reassembled`；凭据 6/10 字节 BCD 手机号不是身份，`require_auth` 命名 `jt808` 时拒绝启动 | **仅上行**（下行业务命令未做）；**不做平台应答**（`0x8001`/`0x8100`/`0x9105` 等应答需平台侧另实现，与 SL651/HJ 212 的链路/命令应答不同）；**不做主动安全业务**（区域/苏标/粤标报警判定、驾驶行为分析留平台）；**不做消息体业务解析**（`payload` 是原始字节）；明文 TCP、无 ACL 身份；TCP 坏帧丢弃后从下一 `7E` 重扫，无法区分「坏帧」与「噪声里的伪 `7E`」；分包键 `{手机号,消息ID,流水号}` 在终端复用时理论上有串键风险；见 ADR-043 与 §4.31 | `apps/broker_proto_jt808/test/`（CT 6 套件，共 39 例：app/codec/frame/reassembly/publish/listener） |
| JT/T 1078（音视频，S13 P5，**只收流落地**） | **已支持（只收上行媒体流；TCP `30 31 63 64` 魔法字定界；按 `{sim,channel,pt}` 帧聚合为不透明 blob；逐帧独立发布；不转码/不重封装/不分发；不回任何字节；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `jt1078_codec` 解码 `30 31 63 64` + V/P/X/CC（`0x81`）+ M/PT + 包序号 2（BE）+ SIM（BCD[`sim_bytes`]，2016 为 6、粤标为 10）+ 逻辑通道 1 + 数据类型/分包标记 1（DataType 0=I/1=P/2=B/3=音频/4=透传；Subpackage 0=原子/1=首/2=中/3=末）+ `[时间戳 8]`（透传无）+ `[LastI 2 + LastF 2]`（仅视频）+ 数据体长度 2（BE）+ 数据体；头长（`sim_bytes=6`，含魔法）视频 30 / 音频 26 / 透传 18，长度字偏移视频 28 / 音频 24 / 透传 16；无转义、无校验、无填充，靠魔法字与长度字分帧；`jt1078_frame` 处理粘包/拆包/噪声重同步与缓冲上限（`max_packet_bytes` 2048 / `max_buffer_bytes` 65536）；`jt1078_aggregate` 按 `{sim,channel,pt}` 把媒体体按到达顺序聚合、在帧边界（`M=1` 或原子/末包）emit 一个 blob、超 `max_stream_bytes` 截断并标 `truncated`、关闭/空闲时 flush 半帧、`max_streams` 限并发累加器；destination = `jt1078/<sim-hex>/<channel-hex>`（SIM 原始字节大写十六进制 + 2 位通道十六进制），走与 `coap_resource` **同一** publish 缝隙，`payload` = 该帧原始媒体体（不含魔法/固定头/长度字）、`proto_meta` 含 `sim/sim_hex/channel/payload_type/payload_type_name/data_type/data_type_name/stream_type/sn_first/sn_last/packet_count/bytes/truncated/frame_boundary/timestamp/last_iframe_interval/last_frame_interval`；凭据 6/10 字节 BCD SIM 不是身份，`require_auth` 命名 `jt1078` 时拒绝启动 | **只收流落地**（不转码、不重封装 FLV/HLS/PS、不做 RTP/WS 分发、不解析媒体负载语义）；**不回任何字节**（媒体连接无应答；控制信令 `0x9101`/`0x9102`/`0x9105` 由 P4 的 JT/T 808 通道负责）；明文 TCP、无 ACL 身份；坏包头丢弃一字节后重扫，无法区分「坏帧」与「噪声里的伪 `30 31 63 64`」；同通道同 PT 交错发多帧而未置位边界标志时理论上有跨帧拼接；仅支持 `sim_bytes=6`（2016）与 `10`（粤标）；见 ADR-044 与 §4.32 | `apps/broker_proto_jt1078/test/`（CT 6 套件，共 39 例：app/codec/frame/aggregate/publish/listener） |
| JT/T 809（平台间数据交换，S13 追加） | **已支持（只收上行；TCP `5B`/`5D` 定界 + 转义 + CRC-16/CCITT-FALSE；2011/2019 二态；逐帧独立发布；不回任何字节；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `jt809_codec` 解码 `5B` + MsgLength 4（BE）+ MsgSN 4（BE）+ BusinessType 2（BE）+ MsgGNSSCENTERID 4（BE）+ Version 3 + EncryptFlag 1 + EncryptKey 4（BE）+ `[Time 8，仅 2019]` + 报文体 + CRC16 2（BE）+ `5D`；两定界符之间 `5B→5A01`/`5A→5A02`/`5D→5E01`/`5E→5E02` 转义；MsgLength = 未转义整帧长（含定界符与 CRC），固定长 2011 26 / 2019 34；CRC-16/CCITT-FALSE（poly `0x1021` init `0xFFFF` 无反射无终值异或）覆盖 head+body；`jt809_frame` 处理粘包/拆包/噪声重同步与缓冲上限；destination = `jt809/<gnss-center-id-hex>/<business-type-hex>`，走与 `coap_resource` **同一** publish 缝隙，`payload` = 报文体原始字节，`proto_meta` 含 `msg_sn/business_type/business_type_name/gnss_center_id/version/encrypt_flag/encrypt_key/version2019/time/body_len/checksum`，交换类业务另加 `vehicle_no/vehicle_color/sub_business_type`；4 字节 GNSS 中心号不是身份，`require_auth` 命名 `jt809` 时拒绝启动 | **只收上行**、**不回任何字节**（登录/注销/链路检测应答等平台业务未做）；**2019 版靠配置 `version2019` 选择**（线格式不自我标识）；加密体只透传 `encrypt_flag/encrypt_key` 不解密；子业务体不建模；见 ADR-045 与 §4.33 | `apps/broker_proto_jt809/test/`（CT 4 套件，共 25 例：app/codec/frame/listener）+ 第三方 C# 库 `SmallChi/JT809` 交叉核对 `../thirdparty/jt809-csharp/`（§4.33.6） |
| JT/T 905（出租汽车，S13 追加） | **已支持（只收上行；TCP `7E` 定界 + 转义 + XOR；6 字节 BCD ISU；无 2019 头/无分包；逐帧独立发布；不回任何字节；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `jt905_codec` 解码 `7E` + MsgID 2（BE）+ DataLength 2（BE）+ ISU 6（BCD）+ MsgNum 2（BE）+ 消息体 + XOR 校验 1 + `7E`；正文字节 `7D 01`→`7D`、`7D 02`→`7E` 转义还原；`jt905_frame` 处理粘包/拆包/噪声重同步与缓冲上限；destination = `jt905/<isu-hex>/<msg-id-hex>`，走同一 publish 缝隙，`payload` = 消息体原始字节，`proto_meta` 含 `isu/isu_hex/msg_id/msg_id_name/msg_num/body_len/checksum`；6 字节 BCD ISU 不是身份，`require_auth` 命名 `jt905` 时拒绝启动 | **只收上行**、**不回任何字节**（通用/注册/控制等平台侧消息未做）；**仅 6 字节 BCD ISU**；不做消息体业务解析；见 ADR-046 与 §4.34 | `apps/broker_proto_jt905/test/`（CT 4 套件，共 24 例：app/codec/frame/listener）+ 第三方 C# 库 `SmallChi/JT905` 交叉核对 `../thirdparty/jt905-csharp/`（§4.34.6） |
| GB/T 32960（新能源汽车，S13 追加） | **已支持（只收上行；TCP `##` 起头 + 数据单元长度自定界 + BCC 异或；明文体落地、加密体拒绝；逐帧独立发布；不回任何字节；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `jt32960_codec` 解码 `23 23` + MsgID 1 + AskID 1 + VIN 17（ASCII，NUL 填充）+ EncryptMethod 1 + DataUnitLength 2（BE）+ DataUnit + BCC 1；BCC = MsgID 到数据单元末（`[2..len-2]`）逐字节异或；无转义，靠长度自定界（体里的 `##` 不是帧起点）；`jt32960_frame` 处理粘包/拆包/噪声重同步与缓冲上限，伪魔法字/不可信长度丢一字节重扫；destination = `jt32960/<vin>/<msg-id-hex>`，走同一 publish 缝隙，`payload` = 数据单元原始字节，`proto_meta` 含 `vin/msg_id/msg_id_name/ask_id/encrypt_method/data_unit_length/checksum`；17 字节 VIN 不是身份，`require_auth` 命名 `jt32960` 时拒绝启动 | **只收上行**、**不回任何字节**（平台应答/时间同步/查询/设置/控制未做）；**仅 `EncryptMethod=0x01` 明文**，RSA/AES 体拒绝落地；数据单元业务明细不解析；见 ADR-047 与 §4.35 | `apps/broker_proto_jt32960/test/`（CT 4 套件，共 30 例：app/codec/frame/listener）+ 第三方 C# 库 `SmallChi/JTNewEnergy` 交叉核对 `../thirdparty/jt32960-csharp/`（§4.35.6） |
| JT/T 主动安全附件（S13 追加） | **已支持（只收块；TCP `30 31 63 64` 魔法字 + 文件名/偏移/长度；按块独立发布；不重组文件；不回任何字节；出厂 `enabled => false` 零 socket）** | TCP listener（默认不监听，CT 用 `port => 0`）：自写 `jtactive_codec` 解码 `30 31 63 64` + FileName 50（UTF-8，NUL 填充）+ Offset 4（BE）+ Length 4（BE）+ Body(Length)；头长 62，整帧 = 62+Length；无转义/无校验，靠长度自定界；`jtactive_frame` 处理粘包/拆包/噪声重同步与缓冲上限（`max_frame_bytes` 131072 / `max_buffer_bytes` 262144）；destination = `jtactive/<file-name>`，同一文件不同块落同一 destination，走同一 publish 缝隙，`payload` = 块原始字节，`proto_meta` 含 `file_name/file_name_raw/offset/length`；文件名与偏移不是身份，`require_auth` 命名 `jtactive` 时拒绝启动 | **只收块**、**不回任何字节**（上传/查询应答未做）；**不重组文件**（按 `offset` 拼接归消费侧）；文件名含 `/` 会进 destination；魔法字与 JT/T 1078 相同，必须分端口；不做附件内容解析；见 ADR-048 与 §4.36 | `apps/broker_proto_jtactive/test/`（CT 4 套件，共 25 例：app/codec/frame/listener）+ 第三方 C# 库 `SmallChi/JTActiveSafety` 交叉核对 `../thirdparty/jtactive-csharp/`（§4.36.6） |

**S9-F（2026-11-12）真实第三方客户端验证**：三个 agent 协议各用**上游官方 SDK** 跑过端到端证据——
MCP `mcp 2.3.0`（§4.17.9）、ACP `agent-client-protocol 1.0.0`（§4.18.8）、A2A `a2a-sdk 1.3.0`
（§4.19），原始输出与跑法在 [`test/protocol-compatibility/s9f/`](../test/protocol-compatibility/s9f/)。
上表「证据路径」仍是各 app 的 CT 套件；官方 SDK 证据是**额外的、非 CT 的**客户端矩阵，用来回答
「真实第三方客户端能不能跑通」，同时把协议规范偏差（例如 §4.18.8 的 ACP `outcome` 嵌套缺陷）暴露出来。
容量见 [`benchmarks/2026-11-12-s9f-capacity.md`](benchmarks/2026-11-12-s9f-capacity.md)。

---

## 3. 已知约束

- **最近一次追加**：2026-12-02 **CoAP OSCORE（RFC 8613）交付**——S11-E 在 CoAP 前端加上**应用层端到端保护**：逐 listener `oscore => disabled | optional | required`（默认 `disabled`，不启用时行为逐字节不变、零 store 进程），AES-CCM-16-64-128 + HKDF-SHA-256，上下文在 `broker_security.users` 的 `oscore` 子 map（`master_secret` **只允许显式配置**、缺失即启动失败；键/RID 全 hex 字符串），单进程 `coap_oscore_store` 持有全部接收重放窗口并负责 temp-file/fsync/rename 持久化（`oscore_flush_advances` 默认 64，`=1` 为每请求 fsync 的高保证档）。**先认证再前进窗口**（伪造 datagram 拖不动窗口）、**先认证再去重**（重复 CON 拿到同一份受保护回包而不是 4.01）。与 DTLS **正交可叠加**（`transport => udp` + `oscore => required` 是纯应用层保护，`transport => dtls` + `oscore => required` 是双层）。证据：`coap_oscore_SUITE` 19（逐字节比对 RFC 8613 附录 C.1–C.7）、`coap_oscore_replay_SUITE` 21（窗口/持久化/分期刷盘）、`coap_oscore_listener_SUITE` 14（管线/身份/ACL/门控/非目标）、`coap_app_SUITE` 9（`require_auth` 把全 `required` 的 UDP listener 视为可满足），CoAP 合计 **200 例**；`test/protocol-compatibility/s11e/libcoap/` 用 `-DENABLE_OSCORE=ON` 的 libcoap v4.3.5 `coap-client` 打 OSCORE **8/8 PASS**（含重放拒绝与明文被拒）；容量报告 [`benchmarks/2026-12-02-s11e-oscore-capacity.md`](benchmarks/2026-12-02-s11e-oscore-capacity.md)（RTT ≈ 明文 2.3×、单 listener ~1.9k req/s 见顶、`flush_advances=1` ≈ 390 req/s，并据此修复一个 `advances` 累计不归零的真实缺陷）。能力与限制见 §4.24.11、安全面见 `docs/security.md` §12.6.1、ADR 见 [ADR-037](adr/037-coap-oscore.md)。此前：2026-11-29 **retain 覆盖后 bytes 收缩不变补上证据**——`broker_retain:insert/2` 在覆盖已有主题时按 `bytes = S#st.bytes - OldBytes + size_of(Msg)` 重算总字节数，所以用更小的 payload 替换时 `bytes` 仪表必须收缩；缺失减法会inflate 仪表、令 `max_retained_bytes` 溢出检查过早触发，双重减法会under-count、让 store 静默超限。`overwrite_keeps_one_entry_per_topic` 只覆盖了替换为更大 payload 的情形（bytes 从 6 变 18），bytes 收缩这条分支零覆盖。新增 `broker_retain_SUITE:overwrite_shrinks_bytes_when_the_payload_is_smaller`（先用 `<<"v1-and-longer">>` 填主题、再替换为 `<<"s">>`，断言 `OldBytes - NewBytes` 恰好等于旧新值大小之差）；两个源码级变异各自只打红本例：`insert/2` 删掉 `- OldBytes`（bytes 不收缩反而膨胀）与把 `+ size_of(Msg)` 写成 `- size_of(Msg)`（双重减法、bytes 过度收缩）。`broker_retain_SUITE` 17→18、dialyzer 0、xref 382 不变（本改动零新增 unused-export）。此前：2026-11-29 **AMQP vhost 隔离落地**——`connection.open` 只接受 `broker_proto_amqp.vhosts` 配置的 virtual host（默认 `[<<"/">>]`），未知 vhost 回连接错误 530；exchange/queue/binding/consumer 注册表全部按 vhost 分键，默认 `/` 继续映射存储队列 `amqp/<queue>`，其它 vhost 使用 `amqp/vh/<base64url(vhost)>/<base64url(queue)>` 并保留默认 vhost 的 `vh/` 前缀，避免存储名拼接碰撞。新增四个线协议回归（跨 vhost 拓扑与消息隔离、存储名碰撞与保留命名空间、未知 vhost 拒绝、非默认 vhost 独占队列断连清理），AMQP CT **159/159**、`amqp_conn_SUITE` **98 例**；真实第三方客户端证据仍为 23/23。此前：2026-11-29 **AMQP vhost 隔离落地**——`connection.open` 只接受 `broker_proto_amqp.vhosts` 配置的 virtual host（默认 `[<<"/">>]`），未知 vhost 回连接错误 530；exchange/queue/binding/consumer 注册表全部按 vhost 分键，默认 `/` 继续映射存储队列 `amqp/<queue>`，其它 vhost 使用 `amqp/vh/<base64url(vhost)>/<base64url(queue)>` 并保留默认 vhost 的 `vh/` 前缀，避免存储名拼接碰撞。新增四个线协议回归（跨 vhost 拓扑与消息隔离、存储名碰撞与保留命名空间、未知 vhost 拒绝、非默认 vhost 独占队列断连清理），AMQP CT **159/159**、`amqp_conn_SUITE` **98 例**；真实第三方客户端证据仍为 23/23。
此前：2026-11-29 **STUN `attribute/3` replace-or-append 不变补上证据**——`stun_codec` 的 `attribute/3` 对已存在的属性类型执行「删旧补新」（`[{Type, Value} | lists:keydelete(Type, 1, Attrs)]`），保证同类型属性在一条 STUN 消息里唯一（RFC 8489 §14：重复属性让接收方的选择任意化）。`attribute/2` 读值与 `attribute/3` 的 replace-or-append 行为此前只经 `software_attribute_is_comprehension_optional` 间接覆盖（`attribute/2` 读 SOFTWARE），`attribute/3` 的「不重复」不变量零断言。新增 `stun_codec_SUITE:attribute_3_replaces_not_duplicates`（现有 `{16#0006, <<"alice">>}` 调用 `attribute(Attrs, 16#0006, <<"bob">>)` 后断言长度仍为 2、值变为 `<<"bob">>`、另一属性 untouched、新类型 absent 时长度 3 且值正确）；两个源码级变异各自只打红本例：`lists:keydelete` 删成 `lists:filter`（留旧值 → 长度 3 红）与 prepend 改 append（顺序逆转 → `assertEqual` 红）。`stun_codec_SUITE` 21→22、dialyzer 0、xref 382 不变（本改动零新增 unused-export）。此前：2026-11-29 **Pulsar batch 单消息空 payload 体往返补上证据**——一个 batch 内的单消息按 `[meta_size][SingleMessageMetadata][payload]` 排列，单消息的 body 为空（payload_size=0）时，拆分 `<<Payload:PSize/binary, Rest/binary>>` 必须给出空 Payload、且**不**吃掉紧随其后的下一条消息的 `[meta_size]` 头。`batch_payload_roundtrip` 只带非空单消息 payload（`<<"a">>`/`<<"bb">>`），batch 内零字节消息体这条 per-message 边界零覆盖（它是 round-23「空 payload 体」的 batch 级对应物，但边界在 per-message 拆分而非外层 payload 段）。新增 `pulsar_codec_SUITE:batch_message_with_empty_payload`（首条空 payload、次条 `<<"bb">>`，断言首条 payload_size=0/Payload=<<>>、次条头完整、payload=<<"bb">>）；两个源码级变异各自只打红本例：`decode_single_metadata` 把 `payload_size` 从字段 3 误读成字段 4（payload_size 落默认 0、第二条错位）与外层 `num_messages_in_batch` 从字段 11 误读成字段 10（落 undefined）。`pulsar_codec_SUITE` 16→17、全量 CT 见下方证据、dialyzer 0、xref 375 不变。此前：2026-11-29 **Pulsar 空 payload 体往返补上证据**——`pulsar_codec:decode_payload/1` 在读 magic+crc32c 后按 `<<MetaSize:32, Tail/binary>>` 拆出 metadata 与消息体，当 Tail 恰为 MetaSize 字节时消息体为空（`<<>>`）。payload 用例此前都带非空 body（`<<"hello">>`/`<<"data">>`/`<<"raw">>`），零字节消息体这条路径只在命令帧层（无 payload 的命令）被试过，从未穿过带 checksum 的 payload 段。新增 `pulsar_codec_SUITE:empty_payload_roundtrip`（编码 metadata+magic+crc+零字节 body，解码须回 `{seq=7, <<>>}`）；两个源码级变异各自只打红本例：magic+crc 分支的 guard 由 `byte_size(Tail) >= MetaSize` 改成 `> MetaSize`（空体被判 `truncated_metadata`）、metadata/body 拆分多读一字节（`Meta:(MetaSize+1)` → 空体时模式匹配 badmatch）。`pulsar_codec_SUITE` 15→16、全量 CT **2165/2165**、dialyzer 0、xref 375 不变（含本分支 3 个 AMQP/agent_rpc 提交引入的 unused-export，本改动零新增）。此前：2026-11-29 **Kafka `nullable_bytes` 编解码往返补上证据**——`kafka_codec` 有三个平行的 `nullable_*` 家族（string/bytes/array），各自为 `undefined` 写 -1 长度哨兵、并由对应 `get_*` 读回。string 与 array 两对在 `string_bytes_array_roundtrip` 里已有编解码级断言，**唯独 bytes 这对没有**：`nullable_bytes(undefined) -> int32(-1)` 与 `get_nullable_bytes` 对 `int32(-1)` 的 `undefined` 解码此前只经 `kafka_conn_SUITE` 的 Produce 请求路径间接覆盖，纯编解码层零断言。新增 `kafka_codec_SUITE:nullable_bytes_roundtrip`（断言 `undefined`↔`int32(-1)` 双向、且_present_ 值 `<<"batch">>` 仍正常往返不被哨兵吞掉）；两个源码级变异各自只打红本例：`nullable_bytes(undefined)` 改写 `int32(0)`（编码端 `expected int32(-1)` 红）与 `get_bytes` 把 `-1` 解成 `{<<>>, R}` 而非 `{undefined, R}`（解码端 `expected {undefined,<<>>}` 红）。`kafka_codec_SUITE` 11→12、全量 CT **2122/2122**、dialyzer 0、xref 369 不变（注：后续 3 个 AMQP/agent_rpc 提交把基线抬到 375）。此前：2026-11-29 **MQTT-SN 休眠计数游标 `mqtt_sn_asleep` 跨睡眠→唤醒闭环不变补上证据**——listener 用 `mqtt_sn_asleep` gauge 维护「当前睡眠会话数」的实时 census：`handle_cast({sn_sleep, Pid})` 在 grant 时 `gauge_add(mqtt_sn_asleep, 1)`（`release_sleep` 唤醒时 −1、`forget` 过期时 −1）。`broker_metrics:gauge_add/2` 直接回新值，census 可被读取。此前的休眠用例只观测**线缆行为**（DISCONNECT 回显、积压送达、被拒 DISCONNECT 0、超时过期），从不读 gauge：若 grant 漏 +1、或 `release_sleep` 漏 −1，operator 看的 census 会**静默漂移**，无人察觉。新增 `mqtt_sn_conn_SUITE:sleep_asleep_gauge_tracks_the_census`（记录起始值 → 申请睡眠后断言 +1 → PINGREQ 唤醒后断言回到起始值）；两个源码级变异各自只打红本例：grant 时删 `gauge_add(mqtt_sn_asleep, 1)`（唤醒后仍停在起始值、`assertEqual(Base+1, …)` 红）与 `release_sleep` 删 `gauge_add(mqtt_sn_asleep, -1)`（唤醒后停在起始值+1、最终断言红）。`mqtt_sn_conn_SUITE` 34→35、全量 CT **2121/2121**、dialyzer 0、xref 369 不变。此前：2026-11-28 **CoAP Observe 的 Max-Age 窗口续活（通知刷新）补上证据**——`coap_observe:next_seq/3` 在每次通知时同时推进序列并盖 `last_notified => NowMs`，所以 Max-Age 窗口是「距最后一次通知」而非「距注册」；`sweep_observes` 据此判断是否过期。`observe_max_age_expires_relationship` 只测了静默关系到期死亡，从未测活跃关系续活：若 `next_seq` 漏盖 `last_notified`，窗口会自注册起算、活跃关系也会在一个 Max-Age 后被误杀。新增 `coap_listener_SUITE:observe_max_age_renews_on_notification`（3 s 窗口：~0 s 通知一次、等 2 s、~2 s 再通知一次续活窗口到 ~5 s、再等 2 s 后 PUT 仍须收到 v3——此时距上次通知仅 ~2 s 在窗口内，但距注册已 ~4 s 超窗）；一个源码级变异（`next_seq` 不刷新 `last_notified`）只打红本例（第三个 PUT 拿不到通知、超时）。`coap_listener_SUITE` 21→22、CoAP 七套 124→125、全量 CT **2006/2006**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 休眠超时使会话过期补上证据**——`mqtt_sn_conn_SUITE` 的休眠用例只测过「醒来」（`sleep_then_pingreq_wakes_and_delivers_the_backlog`、`sleep_drops_qos0_but_delivers_qos1_after_wake`）与「被拒」（`sleep_cap_denies_the_second_sleeper`），但客户端申请休眠后**再也不回来**的路径零覆盖。`handle_info({timeout, Ref, sleep_expired}, ...)` 的注释明确：「The client asked to sleep until now and never came back. The session is over... messages are still in the partitions for its next CONNECT.」——会话以 `normal` 停止（因此**不发布 Will**，`abnormal(normal) -> false`）、listener 遗忘其会话。若此路径回归（`sleep_expired` 不停止、或 `enter_sleep` 不上膛定时器），会话会**永不死亡**，客户端的 PINGREQ 会唤醒一个本应消亡的会话。新增 `mqtt_sn_conn_SUITE:sleep_expires_the_session_if_the_client_never_wakes`（睡眠 1 秒后从不唤醒，等 1.5 秒后 PINGREQ 收到 DISCONNECT 0 即 §6.13「不知道此客户端」）；两个源码级变异各自只打红本例：`sleep_expired` 返回 `{noreply, St}`（会话继续存活、PINGREQ 收到 PINGRESP → 超时）与 `enter_sleep` 不上膛 `sleep_timer`（会话永不死亡 → 超时）。`mqtt_sn_conn_SUITE` 33→34、全量 CT **2005/2005**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 休眠容量上限拒绝第二个睡眠者补上证据**——`mqtt_sn_conn_SUITE` 的 `sleep_then_pingreq_wakes_and_delivers_the_backlog` 验证了单个睡眠者从申请到唤醒的全流程，但 listener 的 `max_asleep_clients` 上限（并发睡眠者数）从未被测。`handle_cast({sn_sleep, Pid}, ...)` 的注释明确：「Refusing the *sleep* is not refusing the connection: the spec has no packet to say 'too many sleepers', so the gateway answers the DISCONNECT and then behaves as if the client had disconnected for good. Silence (pretending it slept) would lose messages later.」若此路径回归（无条件 grant），第二个睡眠者会假装成功、后续消息静默丢失。新增 `mqtt_sn_conn_SUITE:sleep_cap_denies_the_second_sleeper`（`max_asleep_clients=1`）：第一个睡眠者占槽（PINGREQ → PINGRESP 正常唤醒），第二个被拒（conn 以 `normal` 停止、listener 遗忘其会话，PINGREQ → DISCONNECT 0 即 §6.13「不知道此客户端」）。两个源码级变异各自只打红本例：`sn_sleep` 无条件 grant → 第二个睡眠者 PINGREQ 收到 PINGRESP 而非 DISCONNECT；`sn_sleep` 无条件 deny → 第一个睡眠者 PINGREQ 收到 DISCONNECT 而非 PINGRESP。`mqtt_sn_conn_SUITE` 32→33、全量 CT **2004/2004**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 休眠中 QoS 0 发布丢失、唤醒后积压只含 QoS 1 补上证据**——`mqtt_sn_conn_SUITE` 的 `sleep_then_pingreq_wakes_and_delivers_the_backlog` 验证了 QoS 1 积压在唤醒后送达，但休眠中 QoS 0 发布的去向从未被测。`enter_sleep/1` 明确注释「Sleep = detach. QoS 0 is gone by definition (it never entered storage)」——但 `refute` 型不变量在缺少显式用例时无法抵御回归：若 `enter_sleep` 不再 detach（改为 attach），休眠中 QoS 0 发布会被内联投递，客户端在唤醒前就收到；若 `catch_up` 停止读取分区页，唤醒后积压为空，QoS 1 丢失。新增 `mqtt_sn_conn_SUITE:sleep_drops_qos0_but_delivers_qos1_after_wake`：订阅者休眠期间发布一条 QoS 0 和一条 QoS 1，唤醒后断言 QoS 0 不在积压中、QoS 1 正常送达。两个源码级变异各自只打红本例：`enter_sleep` 中 `detach` 替换为 `attach` → QoS 0 漏出（`refute` 捕获 `unexpected_packet`）；`catch_up_pages` 页读取上限 8→0 → QoS 1 超时。`mqtt_sn_conn_SUITE` 31→32、全量 CT **2003/2003**、dialyzer 0、xref 365 不变。此前：2026-11-28 **CoAP Observe 一个观察关系放弃后另一个仍存活（隔离）补上证据**——`coap_listener_SUITE` 的 CON-Observe 用例此前只测过**单个**观察的重传与放弃（`observe_con_retries_then_gives_up`：一个观察收不到 ACK → 重传耗尽预算 → 放弃）。但同一目的上**两个**观察共享一条 exclusive 订阅的隔离不变量零覆盖：`cancel_pending_map/2` / `maybe_unsubscribe/2` / `maybe_detach/1` 的注释明确强调「一关系的拆除不得取消另一个仍需该过滤器的关系」——若 `maybe_unsubscribe` 无条件退订、或 `maybe_detach` 无视表大小无条件 detach，B 的订阅/会话会被 A 的放弃连带拆掉，B 的流**静默饿死**。新增 `coap_listener_SUITE:observe_give_up_of_one_keeps_the_other`：A、B 两个独立 UDP socket 以 CON 观察同一目的，A 始终不 ACK、B 每次 ACK；两次发布两者都收到，随后 drain 掉 A 自己的重传让其预算耗尽（`observe_ack_timeout_ms=300`/`observe_max_retrans=2`）真正放弃；决定性断言是 A 放弃后 B（在**同一条共享订阅**上）仍收到带更新 Observe 序列的新通知（token 为 B、序列 > 上一通知）。两个源码级变异各自只打红本例：`maybe_unsubscribe` 忽略 `StillObserved` 无条件退订 → B 饿死超时；`maybe_detach` 无视表大小无条件 detach → B 饿死超时。`coap_listener_SUITE` 20→21、全量 CT **2002/2002**、dialyzer 0、xref 365 不变。此前：2026-11-28 **MQTT-SN 多延迟 Will 的投递顺序与重挂补上证据**——`mqtt_sn_conn_SUITE` 的延迟 Will 用例只测过**单个**延迟（`delay=0` 即发、`delay>0` 推迟、`cancelled_by_reconnect`），从未叠加两个不同 `Will Delay Interval`。listener 的 `nearest_due_ms/2` 取表里**最早**的 deadline 上膛、`scan_deferred_wills/1` fire 后**重挂**到幸存者——这两个属性（顺序 + 重挂循环）零覆盖：一处 `min`→`max` 会让后到期的先发，一处漏掉重挂会让第二个 Will 被永久搁置。新增 `mqtt_sn_conn_SUITE:will_delay_fires_the_nearest_first_and_re_arms_for_the_rest`（1s 与 4s 两个延迟 Will 叠放，断主后先断言 1s 者先到且 2.5s 窗口内无其它、再断言 4s 者到）；两个源码级变异各自只打红本例。`mqtt_sn_conn_SUITE` 30→31、全量 CT **2001/2001**、dialyzer 0、xref 365 不变。此前：2026-11-28 **A2A 启动重放（`a2a_task_recovery`）补上证据**——§4.15.2 声明的恢复语义（offset 0 全量重放、`history_lost` 补一条终态、重复 boot 幂等、非法迁移记日志不改写）此前只有纯 fold 的投影测试；真正驱动 `recover/0` 的 boot 路径**零覆盖**（`a2a_task_recovery` 在全部套件里从未被引用）。新增 `a2a_task_recovery_SUITE` 4 例，直接经 `a2a_event:append/5` 写日志、再 `recover/0`、从 registry 读回投影断言。四个源码级变异各自只打红对应的那一例：日志排序反向 → 重放例红（WORKING 变 FAILED）；repair 只构造事件不 append → `history_lost` 例红（1 条而非 2 条）；去掉 repair 幂等识别 → 重复 boot 例红（2 条变 4 条）；fold 把非法迁移直接应用 → 损坏历史例红（COMPLETED 变 WORKING）。全量 CT **2000/2000**（4 个 fresh-VM 批次，124 个 app 套件 + 2 个 extra），dialyzer 0、xref 365 不变。此前：2026-11-28 **出站 Push 的退避调度纠偏**——`a2a_push_worker` 是单 FIFO + 单 timer：定时器消息一到就取队头发送，与那条消息本属于哪一条投递无关。后果有二：一条在退避等待的旧投递把**新任务的首次投递**堵在后面（`push` 组内此前零测试，属真实可观测缺陷），且任何一次唤醒都会让队头那条**早于自身退避**重试。现每条 pending 行带自己的 `due`、队列按 `due` 升序排列、唯一定时器永远为上膛最早到期的那一条（`epoch` 标号让被取代的定时器消息变成 no-op），退避语义（`push_base_backoff_ms`/`push_max_backoff_ms`/`push_max_attempts`/`push_ttl_ms`）一字未动；新增 `a2a_stream_push_SUITE:a_fresh_delivery_is_not_queued_behind_a_backing_off_one` 与 `a_retry_waits_for_its_own_backoff`（`push` 组 5→7、`a2a_stream_push_SUITE` 20→22、全量 CT **1996/1996**、dialyzer 0、xref 365 不变）。此前：2026-11-27 **MQTT-SN 会话内被拒订阅崩溃修复 + DTLS 命名主体 ACL 覆盖**——所有 SUBSCRIBE 拒绝分支（ACL `deny`、非法 topic/QoS/filter）此前把 `suback/6` 返回的裸连接状态当作 gen_server 回调返回值，连接在拒绝瞬间崩溃、客户端收不到拒绝；现统一包成 `{noreply, …}`。补 `mqtt_sn_conn_SUITE:refused_subscribe_returns_a_code_and_keeps_the_session`（被拒订阅回非 0、随后 PINGREQ 仍答）与 `mqtt_sn_dtls_SUITE:named_principal_subscribe_and_publish_are_acl_gated`（DTLS 命名主体 `deny` 下订阅回非 0 且不注册、发布不投递；`allow` 正控投递）——会话内 ACL-deny 路径此前零协议级测试。`mqtt_sn_conn_SUITE` 29→30、`mqtt_sn_dtls_SUITE` 6→7、全量 CT **1994/1994**、dialyzer 0、xref 365 不变。此前：2026-11-27 **MQTT-SN 无会话 QoS −1 发布过 ACL**——会话less 的 fire-and-forget 发布是匿名发布，`deny` 姿态下此前直接落盘/推送、绕过 ACL；现走 `authorize(publish)` 丢弃 + inc `authz_failures`，与会话内 `not_authorized` 一致；`mqtt_sn_conn_SUITE` 23→24、全量 CT **1992/1992**、dialyzer 0、xref 365 不变。此前：2026-11-27 **发现面 ACL（CoAP）**——`/.well-known/core` 的 link-format 文档逐项过 `authorize(subscribe)`，retained 目的地在策略列表/`deny` 姿态下不再泄露被拒目的地（静态 `resources` 不过滤）；`coap_resource_SUITE` 14→16，全量 CT **1991/1991**、dialyzer 0、xref 365 不变。此前：2026-11-21 **当前口径校正**——§4.24 CoAP 用例数按 OTP 29.1.2 实测更正为**全局 121 例 / 全量 1579 例**（详见 §4.24「当前实测」）；此前：2026-11-20 §4.24 Block2 服务端分块收口（2026-11-17~18 **兼容性整改与边界推进**——§4.25〔AMQP / MQTT / MQTT-SN 标准整改、RQ-01 消费锚点、MQTT-SN DTLS〔§4.11 / `docs/security.md` §12.8〕〕与 §4.6 JetStream MVP）；此前：2026-11-16 **S11-C 互操作证据**——新增 [`test/protocol-compatibility/s11c/libcoap/`](../test/protocol-compatibility/s11c/libcoap/)：真实 **libcoap v4.3.5 `coap-client`** 打真实 DTLS-PSK 监听器，8/8 PASS（握手、GET/PUT/DELETE、CON/NON、Block1 分块上传、错 PSK、未知身份、明文被拒），据其修复两条 Block1 实现缺陷（§4.24.9.1）；CT **1373/1373、84 套件**（CoAP 六套 113 例），当时**Block2 未实现**已作为限制写进 §4.24.4。**后续（2026-11-20）**：服务端 Block2 分块落地（§4.24.4 更新），CT 1573/1573。此前一次：2026-11-16 **S11-C**——CoAP over **DTLS（PSK）** 落地（§4.24.8 新增）：cert-free PSK、身份即 principal/tenant、串行握手 + 会话/每主体双上限、关闭清理、诱饵密钥挡用户名枚举；`coaps` 进入 `credential_capable/0`，`require_auth` 分协议门控（`coap` 拒启 / `coaps` 需 DTLS）。CT **1372/1372、84 套件**（CoAP 六套 112 例，含 DTLS 14），容量报告落盘 [`benchmarks/2026-11-16-s11c-dtls-capacity.md`](benchmarks/2026-11-16-s11c-dtls-capacity.md)；**当时仍无 libcoap 真实客户端证据**（S11-C 明确单列推迟，随后已补齐）。此前一次：2026-11-15 **S11-B**——更新 §2 的 CoAP 行与 §4.24：CoAP Observe（RFC 7641）注册 / 通知 / 取消落地，listener 兼 notify pid、CON 通知 datagram 级重传（**不是 QoS 1**）、NON 至多一次、`Max-Age` 兜底；CT 96 例（CoAP 五套），**仍无 libcoap 真实客户端证据**，DTLS 留 S11-C。此前一次：2026-11-15 S11-A——新增 §4.24：CoAP（新 app `broker_proto_coap`；自写编解码、资源路径直映射 `broker_router` destination、CON 级 dedup + Block1 重组，CT 73 例）。再此前：2026-11-14——新增 §4.22：STUN / TURN（S10-C，独立 app `broker_ice`；手写编解码、长期凭据接同一张 `users` 表、CT 72 例，**仍无真实第三方客户端证据**）与 §4.23（S10 能力/限制清单）。2026-11-13 的 §4.21（S10-B 信令内核）与 §4.20（S10-A 连接层）保留为当时事实。再此前：2026-11-13——新增 §4.20：WebRTC 信令前端（S10-A，只有连接层；CT 45 例）。再此前：2026-11-11——新增 §4.12：MQTT over QUIC（S8-D，EMQX `emqtt` 1.16.1 真实客户端 8/8 + CT 17 例）。再此前：2026-11-10——§4.11 MQTT-SN 1.2（S8-C，`mqtt-sn-tools` 0.0.7 真实客户端 10/10 + CT 84 例）；再此前：§4.13 MQTT over WebSocket（S8-B，paho-mqtt 2.1.0 `transport="websockets"` 8/8 + CT 19 例）。§4/§4.1~§4.10 原文保留为当时事实

- **不实现自编客户端互测**：S5 Gate 要求「通过真实第三方客户端集成测试，无自编客户端互测」。
- **Pulsar 版本兼容**：`pulsar-client` 版本须与待接入 Pulsar 集群版本兼容；S5 前复查最新稳定版。
- **AMQP 版本分支**：Qpid Proton 为 AMQP 1.0；若目标 Broker 为 AMQP 0.9.1，改用 `amqp091` / `pika`。

---

## 4. MQTT 行：S1 预填 + S2-C 追加（非 S5 终态）

> 这一行是 **S1 期间的实现事实记录**，不是 S5 的兼容性结论。T15 已把真实客户端兼容性落成 `test/protocol-compatibility/mqtt/`（paho-mqtt 2.x 宿主 + mosquitto 2.1.2 容器 + 透明 TCP tee + 生产 codec 的逐帧字节对比），本节末尾的 T15 块是其证据。其余证据来自 `apps/broker_proto_mqtt/test/{mqtt_frame,mqtt_conn,mqtt_listener}_SUITE.erl`（真实 TCP + 真实 `mqtt_conn_fsm`；S1 时共 54 例，S2-C 后 81 例，见 §4.1）、`apps/broker_security/test/broker_security_SUITE.erl`（7 例）与 `test/integration/s1_e2e_SUITE.erl`（T13：同一组端到端用例跑 `wal`/`memory`，12 例）。设计条款溯源见 [`design/s1-mqtt-vertical-slice.md`](design/s1-mqtt-vertical-slice.md) §4.1/§4.5 批注与 §13 L1~L20、M1~M16。

> **T13 追加（2026-11-06）**：`test/integration/s1_e2e_SUITE` 把 T12 的 listener 与 §8 的端到端断言接起来：`wal` 组验证 QoS1 的 PUBACK→append→cursor/committed 全链路、非 clean 重连恢复订阅集合、三条离线消息按 offset 序追赶；`memory` 组在同一份用例清单下断言 E12（SUBACK `0x80`、超限 PUBLISH 断连且零 append）与 QoS0 无积压，**不用 skip**。这是 Gate「`broker_storage` 的 WAL 与内存实现可互换」的套件级证据；`kill -9` 级 R1a/R1b/R2~R7 归 T14（已交付，见下条）。

> **T14 追加（2026-11-06）**：崩溃矩阵已在**真实容器**里交付——release（`rebar3 as t14 release`）跑在 `erlang:28.3.1.0`（宿主同版本 OTP 28.3.1 / ERTS 16.2），数据目录 bind-mount 到宿主 ext4（`wal_writer:check_filesystem` 的真实条件），`docker kill -s KILL` 注入崩溃，paho-mqtt 2.x 客户端跑在宿主。**默认档（K=64 / 100 ms）与零回退档（K=1 / 0 ms）各 8/8 PASS、零 FAIL**。与协议对端直接相关的结论：R1a 收过 PUBACK 的消息在 kill 后从 WAL 完整回放；R1b 订阅**集合**在崩溃后免重发 SUBSCRIBE 仍生效（`session_present=1`）；R2 未 ack 的并发发布只可能"全丢或成无空洞前缀"，默认档恢复 31/200、零档 29/200，全部为 `msg-0000..` 前缀；R3 默认档 cursor 退到 33（两次 33/34，重放 18/17 条、零丢失），零回退档**确定地**停在 51=N+1（重放 0、重复 0）——**重复窗口与 `cursor_max_regress` 参数语义一致**；R4 撕裂尾 3196→3198→3196、20 条全回（零档 3198→3200→3198，断言是回到撕裂前大小）；R5 QoS0 零存储零投递；R6 20k 条恢复 208.836/204.706 ms < 500 ms；R7 已投递未 ack 的消息重连后重发、无丢失。偏差 M13（宿主驱动）/M14（R6 只计 `recover/2`）/M15（compose 不可用改 CLI）不影响上述协议行为。

> **T15 追加（2026-11-06）**：真实客户端兼容性套件在 `test/protocol-compatibility/mqtt/` 交付（用法与用例映射见该目录 `README.md`）。拓扑是 T14 的 release（`erlang:28.3.1.0` 容器，端口 `18831`）+ 宿主 `127.0.0.1:18832` 的透明 TCP tee；tee 把双向字节落盘，`t15_capture.erl` 用**生产 `mqtt_frame`** 逐帧 `decode→encode` 并与真实字节比较。**8/8 用例 PASS、46/46 帧 `roundtrip=ok`**（c2s + s2c）。逐项证据：
> - `paho311-full`：CONNECT（clean、keepalive=1、guest/guest）、SUBSCRIBE `t15/paho/#` qos1、QoS1 PUBLISH、**双向 PUBACK**（客户端 ack 投递的 `40020001`，broker ack 发布的 `40020002`）、PINGREQ `c000`/PINGRESP `d000`、DISCONNECT `e000`；CONNACK `20020000`、SUBACK `9003000101`，全部字节一致。
> - `mosq-pubsub`：mosquitto 2.1.2 QoS1 往返，SUBSCRIBE/PUBLISH/PUBACK 字节与 paho 同类帧同构；`mosquitto_sub`/`pub` 必须显式 `-i`（空 ClientID 按 §4.2 拒绝）。
> - `paho-v5-refused` / `mosq-v5-refused`：v5 CONNECT ⇒ CONNACK **`2003008700`**（v5 帧型、零属性、reason `0x87`），paho 与 mosquitto 都读出 **135 = 0x87**（"Not authorized"）后关闭。**M16**：原先的 3.1.1 帧型 `20020087` 会让 paho 在属性解码器抛 `IndexError`、mosquitto 报 network protocol error，拒绝原因根本到不了用户；现已修正（3.1.1 其它响应字节不变）。
> - `paho-qos2-refused`：QoS2 PUBLISH（固定头 `34`）在 parse 期被拒（`bad_publish_qos`），无 PUBREC/PUBCOMP、零存储零投递、连接关闭。
> - `paho-retain`：入站 retain=1（`33`）被接受并投递为 retain=0（`32`），payload 原样。
> - `paho-will-ignored`：Will CONNECT 的 flags=`ce`，异常断连后订阅端**零投递**。
> - `paho-bad-filter`：含 NUL 的 filter（`t15/bad/\x00`）通过 paho 本地校验，broker 在 codec 拒绝（`embedded_null`），**无 SUBACK**、直接断连。
>
> 预期之外没有发现新的协议偏差；M16 是唯一的产品代码改动（仅拒绝帧的帧型）。

> **T12 追加（2026-11-06）**：ranch listener 已上线，装配后的 release 节点用 **paho-mqtt 2.x 真实客户端**跑通 CONNECT/CONNACK、SUBSCRIBE/SUBACK、QoS1 PUBLISH→PUBACK、QoS0 与投递（`RELEASE-PAHO-OK`）。这一步立即暴露出一个**真实 CONNECT flags 位移缺陷**（§13 M3：clean session 位被解成 Will，paho 一连接即被拒），说明"手推黄金向量 + round-trip"只能证明自洽、不能证明合规；T15 的价值因此从"首个真实客户端证据"变成"补齐 mosquitto 与更多包型（含 `0x87` 与非法 filter）的字节级对比"。

| 协议 | 状态 | 已支持 | 已知限制 / 转换损失 | 证据 |
|---|---|---|---|---|
| MQTT 3.1.1 | **QoS0/1/2 + Retain + Will**（S1 垂直切片 + S2-C 补齐） | CONNECT/CONNACK、PUBLISH QoS0+QoS1+**QoS2**、PUBACK、**PUBREC/PUBREL/PUBCOMP**、SUBSCRIBE/SUBACK、UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT；topic filter 通配符 `+`/`#`（Annex A 校验）；`clean_session` 两半；`keep_alive`（服务端 clamp）；per-session 订阅集合 + cursor + in-flight 跨连接持久化（R1b/R3/R7）；**retained 树持久化 + 订阅补发 + 零长度清除**；**Will 异常发布**；`mqtt_max_qos` 按后端 capability 派生（E2/E12）；`kill -9` 后恢复行为符合 R1a/R1b/R2~R8（T14，默认档/零回退档双档）；真实 paho 2.x + mosquitto 2.1.2 全链路与逐帧字节一致（T15，10/10） | 见下方 7 条（第 1、5 条已按 S2-C 修订，第 2 条按 S2.5 修订） | `apps/broker_proto_mqtt/test/`、`apps/broker_retain/test/`、`apps/broker_security/test/`、`test/integration/s1_e2e_SUITE.erl`、`test/protocol-compatibility/mqtt/`、`tools/docker/s1_recovery.py` |
| MQTT 5.0（子集） | **S2.5 已实现**（ADR-017），MQ-01/04/05/06/07 后续补齐 | CONNECT properties（session expiry、receive maximum、maximum packet size、user properties、will delay 存储、**request response information**）、PUBLISH properties（payload format、message expiry、content type、response topic、correlation data、user properties、**topic alias**）、SUBSCRIBE subscription identifier（**并随匹配的投递帧下发**）、v5 CONNACK/PUBACK/PUBREC/PUBREL/PUBCOMP/SUBACK/UNSUBACK/DISCONNECT reason codes、session expiry 落盘与 boot 清理、`$share/{group}/{filter}` 复用 Shared 投递、CONNECT `Maximum Packet Size` 出站丢弃、**AUTH 增强认证（challenge/response，`broker_auth` 方法派发）**、**CONNACK 能力回填（retain / wildcard / subscription-identifier / shared-subscription available）** | QoS2 仍**不是 exactly-once**（跨崩溃至少一次）；Topic Alias 与 Response Information 默认关闭，需 `mqtt_topic_alias_maximum` > 0 / `mqtt_response_information` 配置；`$share` 只有单节点内的竞争消费，跨节点（`cross_node_delivery`）显式拒绝（MQ-15）；见 §4.2 / §4.25 | `apps/broker_proto_mqtt/test/mqtt_frame_SUITE.erl`（31 例）、`mqtt_conn_SUITE.erl`（v5 用例）、`docs/adr/017-mqtt5-properties-and-compat.md` |

**逐条限制（协议对端可观察的行为，不是内部 TODO）**：

1. ~~QoS2 / Retain / Will 一律不实现~~ → **S2-C 已实现**（详见 §4.1）。仍然非静默的只有**超限**：超过 `mqtt_max_qos` 的 PUBLISH（含 `mqtt_max_qos=1` 时的 QoS2）⇒ **直接断连、不发任何 ack**；SUBSCRIBE 里任一 topic 请求的 QoS 超限 ⇒ SUBACK 对应返回 `0x80` 且不建订阅（其余 topic 不受影响）；QoS2 状态超过 `max_qos2_state_per_session` ⇒ 断连并计 `qos2_state_overflow`；retain 树超过上限 ⇒ 不写入但消息正常转发（计数 `retain_overflow`）。
2. **MQTT 5.0 已接受（S2.5）**：`Protocol Level = 5` 的 CONNECT 正常解析并回 5 字节 v5 CONNACK（`20 03 00 00 00` 形状）。只有 **>= 5 且本实现不认识的级别**才拒绝，回 **`20 03 00 84 00`**（v5 CONNACK：flags=0、reason=`0x84` Unsupported Protocol Version、零属性）；3.1.1 及更旧的级别仍回 3.1.1 帧型 `20 02 00 01`。**v5 客户端的所有拒绝都必须用 v5 帧型**：空 ClientID 回 `20 03 00 85 00`（Client Identifier not valid），认证失败回 `20 03 00 86 00`。旧 T15 的 `paho-v5-refused`/`mosq-v5-refused` 断言（`0x87`）已作废，用例改为 `paho-v5-connect` / `mosq-v5-pubsub`（真实 paho/mosquitto 均连接成功）。（2026-11-22 追加：MQ-16 落地后 **Protocol Level 3 的 `MQIsdp` CONNECT 已被接受**，不再回 `20 02 00 01`；仍被拒绝的只有本实现不认识的级别，如 3.1.1/5.0 之外的 `6`。3.1 与 3.1.1 在 CONNECT 之后报文形状相同。）
3. **非法 topic filter 的 SUBSCRIBE 是断连，不是 `0x80`**（§13 L13）：filter 在帧解码阶段就校验（Annex A / §4.7 形状），因此整个 SUBSCRIBE 包属于畸形包 ⇒ 关连接、**无 SUBACK**。`0x80` 只覆盖"请求 QoS 超过有效上限"。客户端若指望逐 topic 部分成功，需要自己保证 filter 合法。
4. **离线追赶没有优先级、没有独立队列**（设计 §5.2 E7）：重连后从 cursor 顺序读，追赶期间新到的消息与积压消息**按 offset 混在同一序列**投递；积压极深时首条消息延迟随深度线性增长（单连接顺序读）。段文件在 S1 不删，所以"理论全量可追"，但追赶深度上限要等 S2 的 retention 策略才有明确契约。
5. **at-least-once 的两个形状**（§13 L8 + §5.3 + ADR-018 §18.3）：(a) 一条连接对同一个未确认的消息**只投一次**，没有重试定时器——重发只发生在**重连**（blob 恢复项按 **同一 packet_id + DUP=1** 投一次；QoS2 已 `PUBREC` 的那些改发 `PUBREL`）；(b) `.inflight` 默认攒批刷盘（`inflight_flush_interval_ms`，默认 100 ms），崩溃后 blob 回退可能让**不同消息复用同一 packet_id**（按 id 去重的客户端会误判）。`inflight_flush_interval_ms = 0` 是已实现的零回退档；T14 已按默认档 / 零回退档各跑一轮，两档都不丢消息（R7/R8），默认档允许重发、零回退档把回退窗口压到最小。
6. **QoS2 不是 exactly-once**（ADR-012 §12.1）：线协议的四步握手与跨重连不重复成立；**跨崩溃允许重复**（至少一次 + DUP）。客户端不得依赖"broker 崩溃后消息只到一次"来去重，必须自己按业务键幂等。
7. **没有背压，只有停投**（§13 L14）：per-session in-flight 窗（`max_inflight`，默认 64）满了之后本轮不再投新 QoS1，等 PUBACK 或轮询 tick；不通知发布者、不丢消息、不断连，也**没有慢消费者隔离**（归 S2）。另有一条方向安全的副作用：QoS0 订阅离线时没有连接替它 skip，其分区 `committed` 停在最早未读消息（偏低＝多留数据，绝不 truncate、不丢）。

**认证面**：`broker_security` 是配置驱动桩——`authenticate/2` 失败措辞恒为 `bad_username_or_password`（不区分"用户不存在"与"密码错"），`authorize/2` 一律 `allow`，`tenant_id/1` 从用户表取（ADR-009 的 `tenant_id` 必填）；**匿名 CONNECT（无 username 且无 password）被允许，principal = client_id**（§13 L10）。空 client_id 拒绝（`0x02` Identifier rejected），因为 S1 的会话表以它为键。


### 4.1 S2-C 追加（2026-11-07）：QoS2 / Retain / Will 已实现

> S1 的「拒绝策略」是当时的**事实记录**，已被本节取代。三条能力现在都是实现，而不是拒绝；证据是帧级 CT 用例 + 真实客户端用例 + 崩溃恢复用例三层。

**QoS2（ADR-012 §12.3 + ADR-018 §18.3）**

- 帧层：`PUBREC(5)` / `PUBREL(6)` / `PUBCOMP(7)` 双向编解码，固定头 flags 按 §3.6/§3.7 校验（PUBREL 是 `0b0010`，另两个 `0b0000`）；PUBLISH 与 Will 的 QoS 放宽到 0..2。
- 出站：投递 `PUBLISH qos=2` → 收 `PUBREC` 只回 `PUBREL`、**cursor 不动** → 收 `PUBCOMP` 才推进 cursor。半途收到错误的 `PUBACK`（peer bug）不推进 cursor、不断连。
- 入站（Method A）：`PUBLISH qos=2` 先投递再回 `PUBREC`，`received` 只做去重；同一 packet id 的重发只回 `PUBREC`、不再投递第二次；收 `PUBREL` 回 `PUBCOMP`。
- 跨重连：`.inflight` 形状 v2 带 `released`/`received`（见 `storage-and-recovery.md` §9.1）；未 `PUBREC` ⇒ 同 packet id `DUP=1` 原级别重发，已 `PUBREC` 未 `PUBCOMP` ⇒ **只发 `PUBREL`**，不重发 PUBLISH。
- **承诺边界**：线协议四步 + 跨重连不重复；**跨崩溃允许重复**（至少一次 + DUP）。不做 exactly-once，任何文档与对外表述不得暗示 otherwise。
- 幂等（ADR-018 §18.3 R1/R2）：未知 `PUBREL` ⇒ 回 `PUBCOMP`；未知 `PUBREC` ⇒ 回 `PUBREL`；未知 `PUBCOMP` ⇒ 忽略。三者都不断连、不推进 cursor、记 `info` 日志。
- 有界状态：`released ∪ received ≤ max_qos2_state_per_session`（默认 100），超限**断连**并计 `qos2_state_overflow`——静默丢 QoS2 状态等于骗客户端。

**Retain（ADR-018 §18.2）**

- 独立 app `broker_retain`：`put/2`（`sync`｜`async`）、`delete/2`、`lookup/1`、`entries/0`、`stats/0`、`flush/0`；持久化到 `<data_dir>/retain/retain.v1`（整树 + `vsn`，损坏/未知版本即启动失败）。
- 订阅时补发：SUBACK 之后按 filter 匹配 `entries/0`，逐条 `retain=1` 发送，投递 QoS = `min(订阅 QoS, 存储 QoS)`；通配符匹配多个 topic 时按字典序，重叠 filter 去重。
- 转发语义：现有订阅者收到的转发帧 `retain=0`（§3.3.1.3：retain 描述存储状态，不是转发标记）。
- 零长度 payload **清除**该 topic：新订阅者收不到；在线订阅者仍收到这条空消息（不吞）。
- 刷盘时机（O6 已签认）：**QoS1/QoS2 的 `retain=1` PUBLISH 先 fsync 落盘再回 PUBACK/PUBREC**；QoS0 走延迟批量。
- 上限（`max_retained` / `max_retained_bytes` / `max_payload_bytes`）：**拒绝写入但正常转发**，计数 `retain_overflow`；不驱逐旧值（否则"最后一个 retained 值"变成随机）。

**Will（ADR-018 §18.1，O5 已签认）**

- CONNECT 保存 topic/payload/qos/retain；**仅内存，不持久化**——broker 重启不补发（与 mosquitto 默认一致）。
- 发布时机：TCP 异常关闭、keepalive 超时、协议错误、内部失败都会发布；**正常 DISCONNECT、broker shutdown 与 takeover 不发布**。takeover 的修正在 2026-11-17 整改：§3.1.2.5 规定同一 ClientID 的新网络连接**取消** Will 而不是触发它，此前实现会在 takeover 时误发。
- Will Delay（v5 §3.1.3.2.2，2026-11-17 补齐）：CONNECT 的 `will_delay_interval` 生效。持久会话（session expiry > 0）把 Will 停靠 `mqtt_will_server`，延迟 = `min(delay, session expiry)`，停靠期间同 ClientID 的重连取消 Will；会话随断开结束（expiry 0 / 3.1.1 clean）时立即发布。停靠的 Will 与内存 Will 同一姿态：**不跨 broker 重启**。
- 发布路径与普通 PUBLISH 一致：QoS>0 走 append（fsync）后 dispatch，QoS0 直接 dispatch；`retain=1` 同步更新 retained 树。
- 全程 `catch`：queue 已停时失败只记日志（不能因为遗嘱发布失败而掩盖真正的停机原因）。

**证据**

| 层 | 用例 |
|---|---|
| 帧（`mqtt_frame_SUITE`） | 27 例（S2-C 时点；S2.5 扩 v5 属性/原因码后共 31 例），含 PUBREC/PUBREL/PUBCOMP 双向、QoS2 PUBLISH/Will、reserved flags |
| 连接（`mqtt_conn_SUITE`） | 50 例（S2-C 时点；S2.5/S3/S8-A 追加后 70 例；2026-11-17 整改后 **81 例**），其中 QoS2/Retain/Will 共 20 例：四步双向、DUP 去重、重连重发两半、未知帧幂等、状态超限、补发/清除/持久化/上限、Will 触发 + 重启不补发 + **takeover 不发布** + **延迟与重连取消**；整改新增 sub-id 投递、RH 0/1/2、No Local、RAP、`0x82`/`0x94` 协议错误 10 例 |
| retain app（`broker_retain_SUITE`） | 18 例：可见性、覆盖、清除、排序、同步/异步落盘、三个上限、覆盖后 bytes 收缩、损坏文件 |
| 崩溃（T14 R8） | QoS2 收 `PUBREC` 后 `kill -9`；重启后客户端重发 `PUBREL`，broker 幂等回 `PUBCOMP`；消息至少投递一次、cursor 最终推进。**默认档与零回退档都 PASS** |
| 真实客户端（T15） | `paho-qos2`（双向四步 + 字节一致）、`paho-retain`（补发 retain=1 / 转发 retain=0 / 空 payload 清除）、`paho-will`（异常断连发布）、`paho-will-skipped`（DISCONNECT 抑制）、`mosq-qos2`（mosquitto 2.1.2 双向） |

---

### 4.2 S2.5 追加（2026-11-08）：MQTT 5.0 子集

> 范围冻结在 [ADR-017](adr/017-mqtt5-properties-and-compat.md) §17.1。原文记的是「未实现的项（topic alias、request-response、AUTH）不在本子集，**S5 也未纳入，仍未实现**」——**该结论已于 2026-11-21 作废**：Topic Alias（MQ-04）、Request Response Information（MQ-06）、AUTH 增强认证（MQ-05）与 Subscription Identifier 下发（MQ-01）均已在 `mq-auth-connack` / `mq-request-response` 及其后续落地，实现细节见 §4.25 与 §4.2 下方各条。

**帧层（`mqtt_frame`）**

- `decode/2` / `encode/2` 接受 `4 | 5`；`decode/1` / `encode/1` 保持 3.1.1 语义，3.1.1 路径从不读取 properties 长度。
- v5 CONNECT/PUBLISH/SUBSCRIBE/UNSUBSCRIBE/PUBACK/PUBREC/PUBREL/PUBCOMP/SUBACK/UNSUBACK/DISCONNECT 解析与编码；CONNACK 带属性长度。
- properties：变长整数长度前缀；未知 id 与重复单值 id **拒绝**；`user_properties` 累积保序。
- 3.1.1 出站字节不变：`encode(F)` 与 `encode(F, 4)` 逐字节相等（`mqtt_frame_SUITE:v5_311_outbound_bytes_unchanged`）。

**连接层（`mqtt_conn_fsm`）**

- CONNECT properties：`session_expiry_interval`、`receive_maximum`、`maximum_packet_size`、`user_properties`；level 5 的出站帧全部走 `encode/2,5`。
- `receive_maximum` 收窄出站窗口：`inflight_limit = min(max_inflight, ReceiveMaximum)`；3.1.1 的默认 65535 使该 min 无效。
- `maximum_packet_size`（服务端配置 `mqtt_max_packet_size`，默认 0=关闭）：入站整帧超限 **断开且不 ack**（`mqtt_packet_too_large`）；出站 PUBLISH 超过客户端上限 **丢弃并计数**（`mqtt_publish_dropped_oversize`），重投递路径仍持有该消息。
- properties → `proto_meta`（§5.1.1）；`message_expiry_interval` 与 `message_ttl_ms` 取更早的绝对期限，出站按剩余秒数回填。
- reason code：v5 PUBACK 无匹配订阅回 `0x10`；CONNACK 拒绝按 3.1.1 码映射（1→`0x84`、2→`0x85`、4→`0x86`）。
- session expiry：`Persist = session_expiry > 0`（3.1.1 仍由 `clean_session` 决定）；断开时把 `session_expires_at` 写入 `.inflight` blob；boot 扫描过期会话并按 clean-session 顺序拆除（disk → Router → memory）。
- `$share/{group}/{filter}`：非空 group、无通配符、合法真实 filter；`join(shared, ...)` 建组，UNSUBSCRIBE 走 `leave`；SUBACK 返回请求 QoS。
- Subscription Identifier（v5 §3.3.4，2026-11-17 补齐）：SUBSCRIBE 的 `subscription_identifier`（单个正整数；多个 = 0x82 断连）按真实 filter 存入会话并随 `.inflight` blob **v3** 跨重连保留；单副本投递的出站 PUBLISH 携带**全部**匹配订阅的 identifier（可重复 0x0B 属性），No-Local 抑制的订阅不计入。客户端→服务端的 PUBLISH 携带该属性 = 协议错误 **0x82 断连**。
- SUBSCRIBE 选项（v5 §3.8.3.1，2026-11-17 补齐）：**No Local**（本连接自己的发布不再回投，共享订阅上置位 = 0x82 断连）、**Retain As Published**（置位时转发保留消息原 retain 位）、**Retain Handling**（0 = 补发；1 = 会话已有同 filter 订阅则不补发；2 = 不补发；3 = 畸形断连）。选项随 blob v3 跨重连保留；UNSUBSCRIBE 一并清除 id 与选项。
- topic_alias（v5 §3.3.2.3.4，2026-11-21 补齐）：env `mqtt_topic_alias_maximum`（默认 **0** = 关闭入站别名）。0 时 CONNACK 不发 `topic_alias_maximum`、入站 PUBLISH 携带 `topic_alias` 按 **0x94** 断连（保留历史零回归行为）。>0 时 CONNACK 宣布该上限并启用入站别名：alias 0 或超过该上限 = **0x94**（MQTT-3.3.2-8/-9）；「非空 topic + 合法 alias」登记/覆盖映射、空 topic + 未登记 alias = 0x94、空 topic 无 alias = 0x91（§3.3.2.2）。**出站**别名的上限取自**客户端自己在 CONNECT 里发的 `topic_alias_maximum`**（MQTT-3.3.2-11），与本 env 无关：客户端未给/给 0 则该连接完全不出站别名；给 N 则按 topic 分配 1..N 并写进 PUBLISH 属性（topic 名照常并存，用尽即停发、不回收）。别名映射表只存活于本次网络连接——**不得跨 Network Connection 携带**（MQTT-3.3.2-7），所以 clean=0 重连后别名表清空、会话 blob 仍是 **vsn 3**、不含别名键。

**证据**

| 层 | 用例 |
|---|---|
| 帧（`mqtt_frame_SUITE`） | 31 例，含 v5 CONNECT/PUBLISH 属性往返、未知 property 拒绝、level 5 接受、3.1.1 字节不变 |
| 连接（`mqtt_conn_SUITE`） | v5 CONNACK 形状、级别 6 的 `0x84`、properties 送达订阅端、PUBACK `0x10`、`$share` 单成员投递、`receive_maximum=1` 窗口 |
| 全量 | `rebar3 ct` **397/397**；`dialyzer` 0 warnings；`xref` 无新增未使用导出 |

---

### 4.3 S3 追加（2026-11-08）：CloudEvents 1.0 标准化层

> 范围与冻结决策见 [ADR-020](adr/020-cloudevents-codec-policy-binding.md)；执行计划与交付记录见 [`design/s3-cloudevents-execution-plan.md`](design/s3-cloudevents-execution-plan.md)。默认策略仍是 `pass_through`，**MQTT 3.1.1 线上字节不变**；本节只描述启用后新增的能力与限制。

**规范范围**

- 只实现 **CloudEvents 1.0 JSON Format**；Avro / Protobuf 不在 S3。`specversion` 只接受 `"1.0"`，其他值按 `unsupported_specversion` 拒绝。
- 运行时事件视图是 `#broker_message.event` 的 `map()`（ADR-009 的槽位不变）；`#cloud_event{}` 记录仅保留为 README §3.1 接口说明。
- 校验项：必需属性 `specversion/id/source/type` 非空且为 UTF-8；可选属性类型；`time` 为 RFC3339；`data` 与 `data_base64` 互斥；`data_base64` 合法 base64；扩展名 `[a-z0-9]{1,20}`、值限 string/boolean/integer/float、单事件 ≤ 32 个。

**检测与策略（按租户 + 目的地，首个匹配）**

| 策略 | 不是 CloudEvents | 是但非法 |
|---|---|---|
| `disabled` / `pass_through` | 恒等，不解析 | 恒等，不解析 |
| `validate_if_present` | 恒等 | 拒绝，`{error, {event_invalid, Why}}` |
| `required` | 拒绝，`{error, {event_invalid, event_required}}` | 拒绝 |
| `normalize` | 拒绝 | 合法则写 `event`；payload 字节不改写 |

检测顺序：MQTT 5 `user_properties` 含 `ce-specversion` → Binary Mode；`content_type = application/cloudevents+json` 或 payload 是含 `specversion` 的 JSON 对象 → Structured Mode；否则不是 CloudEvents。

**MQTT Binding 与转换损失（README §4.1：不得静默丢弃）**

| 方向 | MQTT 3.1.1 | MQTT 5.0 |
|---|---|---|
| Structured（事件 JSON） | 支持（payload 自描述；无 `content-type` 元数据） | 支持，并写 `content_type = application/cloudevents+json` |
| Binary（`ce-*` 上下文 + 原始 data） | **不可表达**：返回损失报告，列出全部 `ce-*` 属性（含必需四项），data 字节仍传输 | 支持：上下文写 `user_properties` 的 `ce-*`，`datacontenttype` 映射到 `content_type` |

`broker_event_binding:to_mqtt/3` 返回 `#{mode, target := mqtt, version, losses, preserved}`；`losses` 非空即表示该次转换非无损，调用方必须能拿到它。已知非无损项：

1. **3.1.1 的 Binary Mode**：所有事件属性都进 `losses`（协议没有元数据通道）。
2. **Structured → Binary 的 `data`**：JSON term 被重新序列化为字节，字节等价但不是原 JSON 语法（例如空白与键序）；报告记 `data`。
3. **非字符串扩展值**：integer/boolean/float 在 Binary Mode 变成文本（`3` → `"3"`）；报告记 `ce-<name>`。
4. **`data_base64`**：Binary Mode 输出解码后的原始字节，报告记 `data_base64`。
5. **协议侧标识**：offset、Pulsar Message ID、MQTT Packet Identifier 只进 `proto_meta`，**永不覆盖** `event.id`（ADR-005）。

**去重与拒绝**

- 去重默认**关闭**；`{dedup, [{Tenant, Destination, WindowMs}]}` 首个匹配，键 `{Tenant, Destination, source, id}`，窗口过期后同一事件视为新事件。命中时只 ACK、不产生第二次存储；QoS2 仍完成四步握手。窗口是进程内有界表，**不承诺跨重启去重**。
- 转换失败**不 ACK**：MQTT 5 QoS1 回 PUBACK `0x83`、QoS2 回 PUBREC `0x83`（连接保持可用）；MQTT 3.1.1 无拒绝帧，关闭连接让 QoS1/2 发布者重试（Will 仍按异常断连发布）。
- 可选隔离副本：`{quarantine, [{Tenant, Destination, TargetPattern}]}` 命中时把**原始消息**以 `fsync` 追加到目标 destination（默认模板 `$invalid/{tenant}/{destination}`），头部写拒绝原因与原目的地；隔离失败不改变拒绝结果。
- ACL 只用认证主体：策略解析与授权都不读取 `event.source` / `type` / 扩展属性，伪造事件属性不能改变租户或授权结果。

**指标**：`cloudevents_validate_ok`、`cloudevents_validate_failed`、`cloudevents_duplicates`、`cloudevents_quarantined`。

**证据**

| 层 | 用例 |
|---|---|
| codec / 策略 / binding（`broker_event_SUITE`） | 31 例（S3 时点；S5/S6 追加头通道往返后共 35 例）：必需属性缺失、类型错误、非法版本/时间/base64、`data`/`data_base64` 互斥、扩展保留与上限、Structured/Binary 正反向、3.1.1 损失清单、跨协议往返、事件 ID 与 Broker ID 分离、策略解析、去重开/关/过期、隔离副本、ACL 不信任事件属性 |
| 连接（`mqtt_conn_SUITE`） | 2 例（S3 新增）：v5 `required` 拒绝回 `0x83` 且连接继续可用；3.1.1 拒绝关闭且不发 ACK |
| 全量 | `rebar3 ct` **422/422**；`dialyzer` 0 warnings；`xref` 76 条均为预期 unused-export（S3 新增 13 条公开 API/测试入口） |

---

### 4.4 S4 追加（2026-11-08）：复制等级、Fencing 与失去多数派

> 决策见 [ADR-021](adr/021-cluster-control-plane-raft-and-fencing.md)；执行计划与证据见 [`design/s4-cluster-execution-plan.md`](design/s4-cluster-execution-plan.md) §5。**MQTT 线上字节不变**；S4 只改变「什么时候可以 ACK」。

**三档 ACK 与故障边界**

| 等级 | ACK 时机 | 崩溃/分区边界 | 何时可用 |
|---|---|---|---|
| `os_buffer` | 写入 OS 缓冲即 ACK | broker 进程崩溃不丢（页缓存仍在），**主机掉电可能丢** | 始终 |
| `fsync` | 本地 WAL fsync 返回后 ACK | 单机掉电不丢；**网络分区下不保证 split-brain 安全** | 始终 |
| `replicated_commit` | 本地 fsync + 复制到 `replicas`，收到 `quorum = (N div 2) + 1` 个成功（含本地）后 ACK | 少数派副本被隔离时不 ACK；旧 Owner 失去 quorum 时写入被拒 | 仅当 `broker_queue` 已注册复制钩子（`broker_cluster` 启动） |

- `replicated_commit` 失败返回 `{error, {replication_failed, Acks, Needed}}`；本地已 fsync 的副本保留（不回滚），但**调用方不得 ACK 发布者**。
- 默认单副本时 `quorum = 1`，语义等价本地 `fsync`；因此默认单节点行为与 S1~S3 完全一致。
- 未启动 `broker_cluster` 时，队列对 `replicated_commit` 仍返回 `{error, {unsupported_sync_mode, replicated_commit}}`，不做静默降级。

**Fencing**

- 归属变化（assign/migrate/finish）必须携带更大 epoch；状态机拒绝不递增的写入。
- 数据面守卫 `broker_cluster:authorize_append(Partition, Epoch)`：epoch 不匹配或本地不是 owner 时返回 `{error, {fenced, #{partition, expected_epoch, actual_epoch}}}`，队列拒绝 append，发布者拿不到 ACK。
- 分区隔离的旧 Owner 无法更新缓存，但它也拿不到复制 quorum，因此 `replicated_commit` 写入会失败；`fsync` 单节点档不承诺跨分区一致（文档明写，见 ADR-021 §后果）。

**失去多数派**

- **失去多数派时的实际行为**：元数据写（assign/migrate/finish/remove）超时（`quorum_timeout_ms`，默认 5000）返回 `{error, no_quorum}`；`replicated_commit` append 的复制 quorum 拿不到多数派时返回 `{error, {replication_failed, Acks, Needed}}`，发布者拿不到 ACK。`os_buffer`（QoS0）路径根本不进入复制器，因此仍可继续——这是路径分离的结果，不是运行时策略开关。
- CONNACK 拒绝不静默降级：MQTT 5 回 `0x83`，MQTT 3.1.1 断开连接。

> **口径（S6 之后）**：ADR-021 §D4 曾计划 `{on_quorum_loss, reject | os_buffer_only}` 运行时开关。该开关**未实现**，已从 `broker_cluster.app.src` 移除（配置项必须有消费者）；当前行为等价于计划中的 `reject` 档，`os_buffer` 的可用性来自它不经过复制器。

**指标**：`cluster_owner_changes`、`cluster_fencing_rejected`、`cluster_replication_failed`、`cluster_replication_latency_us`、`cluster_no_quorum`。

**证据**

| 层 | 用例 |
|---|---|
| 控制面（`broker_meta_SUITE`） | 10 例：11 表、用户哈希、ACL、partition/node、版本、outbox |
| 单节点集群语义（`broker_cluster_SUITE`） | 11 例（S4 时点；S6 追加 `remote_append_normalises_a_successful_append` 后共 12 例）：assign/epoch、Fencing、迁移两阶段、no-quorum、quorum 前后 ACK、副本不足不 ACK |
| 分布式（`broker_cluster_dist_SUITE`） | 4 例：3 节点组形成/复制、Leader 故障切换、失去多数派、迁移后旧 Owner Fencing |
| 全量 | `rebar3 ct` **447/447**；`dialyzer` 0 warnings；`xref` 121 条均为预期 unused-export |

### 4.5 S5 追加（2026-11-09）：WebSocket 适配器（`broker_proto_ws`）

> 决策与冻结契约见 [`adr/012-qos2-semantics-and-release-state.md`](adr/012-qos2-semantics-and-release-state.md)、[`adr/013-subscription-kinds-and-cursor-ownership.md`](adr/013-subscription-kinds-and-cursor-ownership.md) 与 §2 能力矩阵。**WebSocket 复用 MQTT 的存储/路由/订阅路径**——没有协议专属的存储或投递分支；区别只在「线协议」与「QoS 集合」。

**应用层帧格式**（`apps/broker_proto_ws/src/ws_frame.erl` 拥有 RFC 6455 帧编解码，连接层在 `ws_conn.erl`）：

- 传输层是标准 RFC 6455（握手 + `Sec-WebSocket-Accept` + 帧掩码/分片/close/ping/pong），由 `ws_frame` 自实现，不引入 WS 依赖。
- **文本帧** = 一个带 `op` 字段的 JSON 对象；**二进制帧** = `<<Op:8, HeaderLen:32, Header/binary, Payload/binary>>`，`Header` 是同一份 JSON，`Payload` 是原始消息体。
- 操作：`connect` / `subscribe` / `unsubscribe` / `publish` / `ack` / `ping` / `disconnect`。每条消息经 `broker_router` → `broker_queue`（fsync）→ `broker_subscription`，与 MQTT 完全同路。

**能力矩阵行**（追加进 §2 末尾）：

```
| WebSocket | 已支持 | RFC 6455 传输 + connect/connack、subscribe/suback、publish(qos0/1)/puback、message 二进制投递、ack/ackack、unsubscribe/unsuback、ping/pong、clean_start=false 会话 + 离线追赶、同 client_id takeover、**ACL（`broker_security:authorize/2`）**（2026-11-27）：发布走 `acl_publish_allowed/2` 落盘前判定、订阅走 `acl_subscribe_allowed/2` 在注册订阅前判定；目的地取客户端寻址的原始 destination/filter（无 per-protocol 前缀，规则按客户端可见串书写）、租户取连接自身租户；拒绝用自有协议形状——发布回 `error/code=forbidden`「not authorized」、订阅回 `suback` `granted=false` + `reason=forbidden`，均不落盘/不注册、inc `authz_failures`；匿名连接不进 ACL（`allow`/规则列表下放行、仅 `deny` 姿态拒），与 NATS/Kafka/Pulsar/AMQP/CoAP 一致 | v1 仅 QoS0/1（无 QoS2 握手）；v1 不支持 shared 订阅（明确拒绝）；二进制投递帧（op=3）无 MQTT 风格 QoS2；无 retained/will（归 MQTT 侧） | apps/broker_proto_ws/test/、test/protocol-compatibility/ws/ |
```

**已知限制（协议对端可观察，不是内部 TODO）**：

1. **QoS 仅 0/1**：v1 没有 QoS2 四步握手；`publish` 带 `qos=2` ⇒ `error/bad_qos`。
2. **shared 订阅明确拒绝**：`subscribe` 带 `kind=shared` ⇒ `suback` 返回 `granted=false` + reason（不是断连，也不是静默）。
3. **二进制投递帧无 QoS2 语义**：投递帧（op=3）是「消息」投递，其 `qos` 只取订阅侧 0/1。
4. **retained / will 不在 WS 侧**：这两项由 MQTT 侧 `broker_retain` / 连接 FSM 拥有；WS v1 不复制它们。
5. **ACL（2026-11-27 接入）**：认证后的发布/订阅都过 `broker_security:authorize/2`。目的地是客户端寻址的原始 destination/filter（WS 是项目定义协议，无 per-protocol 前缀，故规则直接按客户端可见串书写），租户取连接自身租户。拒绝形状：发布回 `error` 帧 `code=forbidden`「not authorized」（对应认证失败的 `unauthorized` 帧，401/403 语义），订阅回 `suback` `granted=false` + `reason=forbidden`（对应 shared/非法 filter 的既有拒绝）；两向都不落盘、不注册订阅、inc `authz_failures`。匿名（未认证）连接不进 ACL：`allow`/规则列表下放行、仅 `deny` 姿态拒（与 NATS/MQTT/明文 CoAP 一致）。

**真实第三方客户端证据**（Gate S5「真实第三方客户端集成测试，无自编客户端互测」）：

- 套件在 `test/protocol-compatibility/ws/ws_compat.py`，用 **Python `websocket-client` 1.7.0**（S0.4 客户端矩阵指定的 WS 客户端）驱动一个真实的 `erl -noshell -s ws_broker_boot run` broker 节点（ranch 临时端口、`port=>0`、WAL 后端、ext4 数据目录，启动路径与 `ws_conn_SUITE init_per_testcase` 完全一致）。脚本**不 poke `ws_conn` 内部**，只用浏览器/Node `ws` 会用的同一套 WS 握手与帧 API。
- **10/10 用例 PASS**（`run/report.json`）：`ws-handshake`（RFC 6455 握手 + accept 校验）、`ws-connect-connack`（含重复 connect 拒绝）、`ws-pubsub-qos1`（订阅→qos1 发布→二进制 message→ack→ackack，puback 回显 offsets）、`ws-qos0-no-ack`（qos0 投递 `delivery_id=null`、无需 ack）、`ws-binary-frame`（二进制发布帧 body 字节精确）、`ws-offline-catchup`（`clean_start=false` 重连补发离线消息）、`ws-ping-pong`、`ws-unsubscribe-stops`、`ws-refusals`（非法 filter / shared / qos2 / 未知 op / 坏 JSON / 超限 payload 全部显式拒绝，不崩不挂）、`ws-reconnect-takeover`（同 client_id 二次 connect 触发 takeover，旧连接被关、新连接继续收投递）。
- 套件默认从干净数据目录起步（`--keep-data` 可保留），避免上一次运行的持久会话泄漏进 `ws-offline-catchup`。

**联带修复**（WS 压测暴露的真实缺陷，已修）：`broker_subscription_worker` 的 `cursor_tick` 在快速 connect/subscribe/disconnect churn 下会崩——`cursors_body/1` 对已被 tear-down 的 SubRef 做无条件 `badmatch`（`ets:lookup(?ENTITIES, SubRef)` 返回 `[]`）。修法两处：(a) `flush_sub_cursors/2` 先查 `?ENTITIES`，实体不存在则丢弃 `cursor_dirty` 键并跳过写盘；(b) `teardown_session/2` 改为按 SubRef（而非此前错误的 ClientId）清理 `cursor_dirty`。修复后 `broker_subscription_SUITE` 53/53、全量 CT 无回归。

**证据**

| 层 | 用例 |
|---|---|
| WS 帧编解码（`ws_frame_SUITE`） | 9 例：握手 accept、掩码/分片、控制帧、close 载荷 |
| WS 连接/应用协议（`ws_conn_SUITE`） | **31 例（当前）**：S5 时点 14 例（connect/connack、qos1 往返+ack、qos0 无 ack、二进制帧、unsubscribe、clean=false 追赶、clean 丢弃、非法 filter/shared/超限拒绝、ping/pong、未知 delivery ack、明文 HTTP 拒绝）；S6 追加 `cloudevent_headers_roundtrip`（15）；S7 追加凭据解析、错误凭据拒绝、客户端自带租户被忽略、`require_auth` 四例（19）；trace context 追加往返、`off` 时剥离、非法 `traceparent` 不传播三例（22）；S8-B 追加 `wss_is_served_when_tls_is_enabled`（23）；S12-B 追加连接计数与准入闸门两例（25）；S12-D 追加 `connections_current_tracks_the_connection_lifecycle`（26）；**2026-11-27 追加 ACL 三例**——`acl_denies_a_publish_outside_the_rule`（规则列表内发布放行 + 投递、规则外 `forbidden` 不落盘）、`acl_denies_a_subscribe_outside_the_rule`（规则外 `suback granted=false reason=forbidden` 不注册、规则内投递）、`acl_anonymous_is_not_gated_under_a_rule_list`（匿名连接不进 ACL，规则列表不拒匿名），含正控（31） |
| 真实第三方客户端（`ws_compat.py`） | 10/10 PASS（见上） |
| 全量 | `rebar3 ct` **470/470**；`dialyzer` 0 warnings；`xref` 仅预期 unused-export |

---

### 4.6 S5 追加（2026-11-09）：NATS 适配器（`broker_proto_nats`）

> **NATS core 复用 MQTT 的存储/路由/订阅路径**——`PUB` 经 `broker_router` → `broker_queue`（fsync）→ `broker_subscription`，`SUB` 是普通订阅行；没有协议专属存储或投递分支。区别只在「文本线协议」与「at-most-once 语义」。

**协议范围（`apps/broker_proto_nats/src/nats_conn.erl` 自实现 core NATS 文本协议）**：

- 服务端先发 `INFO`（`server_id` / `version` / `proto=1` / `max_payload` / `headers=false` / `auth_required`），随后处理 `CONNECT`、`PING`/`PONG`、`PUB`、`SUB`、`UNSUB`，投递 `MSG <subject> <sid> [reply] <#bytes>`。
- subject 映射：NATS 的 `.` → broker 的 `/`；订阅通配符 `*` → `+`，`>` → `#`。`>` 的父级匹配差异（NATS `foo.>` 不匹配 `foo`，broker `foo/#` 匹配 `foo`）作为转换损失显式记录，不隐藏。
- Queue group：`SUB <subject> <queue> <sid>` 映射为 `shared` 订阅（`broker_subscription:join(shared, Queue, ...)` + claim/read/ack），同一 group 每条消息恰好投递给一个成员。
- Request/Reply：`PUB <subject> <reply> <#bytes>` 的 reply subject 存入 `proto_meta`，投递 `MSG` 时原样回显；适配器本身不发明 request/response 语义。
- `echo=false`：CONNECT 里 `echo=false` 的客户端不会收到自己发布的消息（消息仍持久化并投递给其他订阅者）。
- `auth_token`：配置后 `CONNECT` 必须携带匹配的 `auth_token`，否则 `-ERR 'Authorization Violation'`。
- `verbose=true`：`CONNECT` / `SUB` / `PUB` / `UNSUB` 返回 `+OK`（默认 false，测试用 `PING`/`PONG` 同步）。

**能力矩阵行**（追加进 §2 末尾）：

```
| NATS | 已支持 | core NATS：INFO/CONNECT/PING/PONG、PUB/SUB/UNSUB、MSG 投递、`*`/`>` 通配符、Queue Group（shared）、Request/Reply（reply subject 透传）、echo=false、token 认证、UNSUB max 自动退订、HPUB/HMSG（2.2 headers，`ce-*` → 消息头）；JetStream MVP（Stream CRUD、托管发布 + PubAck、Durable Pull Consumer、`MSG.NEXT` 批量拉取、`+ACK`/`-NAK`/`+TERM`、元数据持久化）；**ACL（`broker_security:authorize/2`）**（2026-11-27）：发布与订阅都过 ACL，目的地为 subject 的 `/` 归一化形（与存储一致）、租户为连接自身租户；拒绝回 `-ERR 'Authorization Violation'`（与 CONNECT 授权失败同形）+ 关连接，并 inc `authz_failures` | MVP 明确不含：push consumer、Dedup、`STREAM.MSG.GET/DIRECT`、`last_per_subject`/`by_start_time`、镜像/源、KV/Object Store（§4.6 边界）；core NATS 适配器写完 MSG 立即推进自己的 cursor（broker 仍先 fsync 落盘）；`foo.>` 的父级匹配与 NATS 有差异；未协商 `headers` 的客户端收 `MSG`，`ce-*` 属性丢失；**JetStream 托管发布（`$JS...` subject）不过客户端 ACL**（流内部流量，由流声明把关） | apps/broker_proto_nats/test/（`nats_conn_SUITE`、`nats_jetstream_SUITE`）、test/protocol-compatibility/nats/ |
```

**JetStream MVP（2026-11-18 追加，NATS-JS-001~003 最小切片，`nats_jetstream.erl`）**：

- **API**：`$JS/API/STREAM.{CREATE,INFO,DELETE,NAMES}.<stream>`、`$JS/API/CONSUMER.{CREATE,INFO,DELETE}.<stream>.<consumer>`（含 nats.go v1.48 `PullSubscribe` 使用的 legacy `CONSUMER.DURABLE.CREATE.<stream>.<consumer>`），错误体 `{"error":{code,err_code,description}}`（404/10059 stream、404/10014 consumer，nats.go 按 `err_code` 分型）。
- **托管发布**：subject 命中流的 `subjects` 时，`PUB` 改写进 `js/<stream>` 目的地并按请求的 reply inbox 回 PubAck `{"stream":...,"seq":N}`，seq 单调（每流计数器随元数据持久化）。
- **Durable Pull Consumer**：单成员 shared 组（`js-c-<stream>,<consumer>`），DeliverPolicy `all` → M1 的 `anchor => earliest` 实体锚（依赖 §4.25 M1），`new` → tail；AckPolicy `explicit|none`；`filter_subject` 在原 subject 上过滤（不匹配的 offset 直接消费跳过）。
- **拉取**：`$JS/API/CONSUMER.MSG.NEXT.<stream>.<consumer>`，body `{batch,expires,no_wait}`；`expires` 未到而流上有新发布时由服务端主动补送（parked fetch），`no_wait` 立即空回（客户端按超时收尾）。投递 MSG 的 reply 字段是 v1 九段 `$JS.ACK.<stream>.<consumer>.<delivery>.<sseq>.<cseq>.<ts>.<pending>`（`Msg.Metadata()` 可解析）。
- **Ack**：`+ACK` 推进 ack floor、`-NAK` 归还 offset 重投、`+TERM` 结算、`+WPI` 忽略；重投依赖 shared 行的 claim/release 代数（ADR-019）。
- **持久化**：流/消费者元数据落 `<js_data_dir>/streams.term`、`consumers.term`（写时 fsync，`broker_proto_nats` 的 `js_data_dir` 环境配置）；重启恢复流、消费者与游标（已 ack 的消息不重投）。

**已知限制（协议对端可观察，不是内部 TODO）**：

1. **JetStream MVP 边界**（§4.6 JetStream 小节所列含；以下明确不含）：push 消费者、Dedup（`Nats-Msg-Id`）、`STREAM.MSG.GET/DIRECT`、`last_per_subject`/`by_start_time` DeliverPolicy、镜像/源（mirrors/sources）、KV/Object Store、每流独立分区、AckWait/MaxDeliver 的逐消费者覆盖（MVP 用 shared 行默认重投参数）。headers 支持 NATS 2.2 的 `HPUB`/`HMSG`（`ce-*` 作为 CloudEvents Binary Mode 通道，见 §4.10）；未在 CONNECT 声明 `headers: true` 的客户端收 `MSG`，`ce-*` 属性丢失。
2. **at-most-once**：core NATS 没有 ack 握手。适配器在 MSG 写出后立即 `broker_subscription:ack/4` 自己的 cursor；连接在写出后崩溃可能丢这一条（与 NATS core 一致），但 broker 侧消息已 fsync，可被后续订阅/其他成员读取。
3. **`>` 父级匹配差异**：broker 的 `#` 匹配父级，NATS 的 `>` 不匹配。已作为转换损失记录。
4. **每连接一个匿名 client_id**：NATS 无持久会话/客户端标识，重连即新 `ClientId`；不支持 MQTT 式 session takeover。
5. **租户来自身份表**：CONNECT 的 `user`/`pass` 经 `broker_security:authenticate_conn/1` 解析，租户取匹配到的用户记录（`docs/security.md` §2.1）；未配 `require_auth` 时不带凭据的连接按部署默认租户匿名运行，客户端不能自称任意租户。

**真实第三方客户端证据**（Gate S5「真实第三方客户端集成测试，无自编客户端互测」）：

- 套件在 `test/protocol-compatibility/nats/`，用 **官方 `nats.go` v1.48.0**（S0.4 客户端矩阵指定的 NATS 客户端）驱动一个真实的 `erl -noshell -s nats_broker_boot run` broker 节点（ranch 临时端口、`port=>0`、WAL 后端、ext4 数据目录、token 认证开启，启动路径与 `nats_conn_SUITE init_per_testcase` 一致）。Go 程序只调用 `nats.Connect` / `SubscribeSync` / `QueueSubscribeSync` / `Publish` / `Request` / `Flush`，不手写线协议。
- **14/14 用例 PASS**（`run/report.json`；S5 的 11 例 + 2026-11-18 JetStream MVP 追加 3 例）：`nats-connect-info`（真实 CONNECT + INFO + PING/PONG）、`nats-pubsub`、`nats-wildcard`（`*` 单 token、`>` 余下）、`nats-queue-group`（两个成员、10 条消息各恰好一次）、`nats-request-reply`、`nats-no-history`（新订阅不回放历史）、`nats-unsubscribe`、`nats-auto-unsubscribe`（`AutoUnsubscribe(1)` 只投一条）、`nats-echo-false`、`nats-ping-flush`（20 个并发 Flush）、`nats-auth-failure`（错误 token 被拒）；`nats-js-stream-publish`（`js.AddStream` → `js.Publish` 无错且 seq 单调）、`nats-js-pull-ack`（`PullSubscribe`/`Fetch` → `Msg.Ack()` → 再 Fetch 无重投）、`nats-js-redelivery`（不 ack → `Fetch` 重得同一条）。三例均先 `ResetStream`（DeleteStream 忽略 not-found）保证可重复运行。
- 套件默认从干净数据目录起步，避免上一次运行的 WAL 泄漏进 `nats-no-history`。

**证据**

| 层 | 用例 |
|---|---|
| NATS 线协议/连接（`nats_conn_SUITE`） | **27 例（当前）**：S5 时点 15 例（INFO、CONNECT+PING/PONG、pub/sub、`*` 通配符、queue group 恰好一次、request/reply、不回放历史、unsubscribe、UNSUB max、echo=false、非法 subject、超限 payload、auth 失败、未知操作、verbose `+OK`）；S6 追加 `cloudevent_headers_roundtrip`（16）；S7 追加有效/错误凭据、`require_auth`（19）；trace context 追加 `HMSG` 往返（20）；S12-B 追加连接计数与准入闸门（23）；2026-11-27 追加跨租户订阅隔离（24）与 **ACL 发布/订阅拒绝 + 匿名不受规则列表影响**（27） |
| 真实第三方客户端（`nats_compat.py` + `nats.go`） | 14/14 PASS（11 core + 3 JetStream，见上） |
| JetStream 线协议（`nats_jetstream_SUITE`，2026-11-18） | **9 例**：core pubsub sanity、CREATE/INFO/NAMES/DELETE 往返、托管发布 PubAck seq 单调、pull fetch+ack floor、NAK 重投、filter_subject 跳过、DeliverPolicy new 不回放历史、DELETE 流连带消费者 404、元数据重启恢复（含 acked 不重投） |
| 全量 | `rebar3 ct` **485/485**（470 + 15）；`dialyzer` 0 warnings；`xref` 仅预期 unused-export |

**实现期修复**（测试暴露的真实缺陷，已修）：

1. **空 queue 被当成 shared**：`SUB subject  sid`（或 queue 字段为空）被解析成 `Queue = <<>>`，`open_subscription/4` 走了 `join(shared, <<>>, ...)` 分支；shared 的 claim/read 直接按分区读，不做 subject 过滤，于是 `compat/+/leaf` 收到了 `compat/one/two/leaf`。修法：`do_sub(Subject, <<>>, Sid, St)` 归一化为 `undefined`（exclusive）。
2. **`send_raw/2` 返回值**：此前返回 `ok`，`handle_line(PING)` 返回 `{noreply, ok}`，下一轮 `parse/2` 对 `ok` 做记录匹配 ⇒ `{badrecord,ok}`。改为返回更新后的 `#st{}`。
3. **`translate_filter` 兜底**：把普通 token 的兜底子句从 `{error, invalid_subject}` 改为继续累积，避免所有非通配 subject 被拒绝。
4. **测试侧丢消息**：`queue_group_delivers_once` 的 `recv_msg_any2` 同时填两个 socket 的缓冲，却只回传被取消息的那个连接，另一个已读字节被丢弃；改为返回两个更新后的连接。这是测试 harness 缺陷，不是适配器缺陷（服务端日志证明 10 条全部投递）。

---

### 4.7 S5 追加（2026-11-09）：AMQP 0-9-1 适配器（`broker_proto_amqp`）

> **AMQP 复用 MQTT 的存储/路由/订阅路径**——`basic.publish` 经 `broker_router` → `broker_queue`（fsync）→ `broker_subscription`；没有协议专属的消息存储。交换/队列/绑定是本适配器维护的 **瞬态拓扑**（ETS，重启不保留），消息体仍由 `broker_queue` 持久化。

**协议范围（`apps/broker_proto_amqp/src/` 自实现 AMQP 0-9-1 子集）**：

- 握手：协议头 `AMQP 0 0 9 1` → `connection.start`（0/9 + server-properties + `PLAIN` + `en_US`）→ `start-ok` → `tune`（channel-max 2047、frame-max 131072、heartbeat 由服务端配置，默认 60）→ `tune-ok` → `open` → `open-ok`；`connection.close` → `close-ok`。heartbeat 按 0-9-1 规则协商：双方都提案 0 才关闭，双方均非零时取较小值，单方为 0 时采用非零值。
- 通道：`channel.open`/`open-ok`、`channel.close`/`close-ok`（服务端错误以 `channel.close` 回复并关闭该通道，不影响连接）。
- 交换机：`exchange.declare`/`delete`，类型 `direct` / `fanout` / `topic` / `headers`；声明等价性包含 durable/auto-delete/internal 标志，`delete(if-unused=true)` 在仍有绑定时返回 406；headers 按绑定参数 `x-match=all|any`（缺省 all）匹配消息 `headers` 字段，支持同 queue/routing-key 的多组绑定参数与精确 unbind；非法 `x-match` 返回通道 406。auto-delete exchange 仅在曾有绑定且最后一次绑定被成功移除（unbind 或最后一个绑定队列删除）后删除；从未绑定、unbind 未命中或仍有其他绑定/参数集时保留。
- 队列：`queue.declare`（含服务端生成名 `amq.gen-*`；`passive` 声明不存在队列返回 404）、`bind`/`unbind`、`purge`、`delete`。声明等价性包含 durable/exclusive/auto-delete；exclusive queue 属创建连接所有，连接退出即删除；auto-delete queue 在曾有消费者且最后一个全局消费者退出后删除；消费者注册表跨连接计数，exclusive consume 互斥，`queue.delete` 向其他连接发送 `basic.cancel`；`delete` 支持 if-unused/if-empty。队列拓扑记录声明者租户；跨租户 redeclare/access/delete 分别返回 tenant conflict / 403，发布 fanout 在落盘前预判全部目标队列，任一越权即整条拒绝。`queue.purge` 通过队列自有 cursor 持久化删除 ready 消息，保留未 ack 投递与 delivery-tag，不重排逻辑 offset；成功回复前 cursor 状态已落盘。
- vhost 隔离（2026-11-29）：`connection.open` 的 virtual-host 必须在 `broker_proto_amqp.vhosts` 白名单内（默认 `[<<"/">>]`），否则回连接错误 **530 NOT_ALLOWED - vhost not found**。exchange/queue/binding/consumer 注册与 auto-delete 均按 vhost 分键；队列拓扑记录声明者租户，持久化订阅再按 vhost 分 namespace：默认 `/` 保持 `amqp/<queue>` 兼容，非默认 vhost 使用 `amqp/vh/<base64url(vhost)>/<base64url(queue)>`，避免 `a` + `b/q` 与 `a/b` + `q` 等拼接碰撞；默认 vhost 的 `vh/` 前缀保留，声明此类队列回通道 406。因此不同 vhost 的同名队列不会共享拓扑、ready 消息或连接退出时的清理目标。
- 发布/消费：`basic.publish`（方法 + content header + body 分帧；不存在的 exchange 在方法阶段返回通道 404；`mandatory` 不可路由时回 **`basic.return` 312 NO_ROUTE** + 原内容，`immediate` 回通道 540）、`basic.qos`（prefetch 限流）、`basic.consume`/`cancel`、`basic.deliver`、`basic.ack`/`nack`/`reject`（`requeue` 走 `release`，重新投递且 **redelivered=1**）、`basic.recover`（`requeue=true` 重投本通道全部未 ack 投递并置 redelivered=1；`false` 保留未 ack 状态）。`no-local=true` 按连接级 publisher 身份抑制本连接发布的消息，跨通道一致；被抑制的 offset 只对当前 claimant 排除、不占 claim 配额且不推进共享水位，其他连接仍可消费，`basic.get` 不受 no-local 限制。
- publisher confirm（2026-11-17 整改）：`confirm.select` 回 `select-ok`；此后每条发布在 fsync 成功后回 `basic.ack`（tag 从 1 递增）、入库失败回 `basic.nack`；unroutable 的 mandatory 消息先 return 再 ack。
- 事务：`tx.select` 回 `select-ok` 并进入事务模式（可重复调用），事务内 `basic.publish` 缓冲到 commit 才执行，`basic.ack/nack/reject` 延迟到 commit 才完成；`tx.rollback` 丢弃缓冲的发布与确认动作，提交/回滚后仍保持事务模式。`confirm.select` 与 `tx.select` 互斥（406），未 select 事务就 commit/rollback 返回 540。单队列内保持操作顺序；**跨队列不是原子事务**，提交按批次顺序逐条执行，后续失败可能保留先前已执行操作并以通道 406 结束。已提交发布沿用现有 fsync 路径；事务缓冲本身在连接内存中，崩溃会丢失未 commit 的缓冲，通道关闭会回滚并释放仍持有的投递。
- basic properties（2026-11-17 整改）：发布侧全量属性（`content-type`、`content-encoding`、`delivery-mode`、`priority`、`correlation-id`、`reply-to`、`expiration`、`message-id`、`timestamp`、`type`、`user-id`、`app-id`、`headers`）经 `proto_meta` 的 `amqp_props` 保留，投递时原样写回 content header（RPC 的最低条件）。字段表支持全部 0-9-1 类型 `t b B s u I i l f d D S x A T F V`；未知类型字节按帧错误关闭连接（503），不再错位解析。
- 错误可见性（2026-11-17 整改）：未知 method = 通道 540（channel 0 = 连接 503），带 class-id/method-id；未知 delivery-tag 的 ack/nack/reject = 通道 406；未知 consumer tag 的 cancel = 通道 404；认证失败的 `connection.close` 用 **short 403** + shortstr + class/method id（此前把 code 编成 shortstr 字符串，真实客户端直接解码失败）；未解析帧 = 连接 503。`connection.start` 宣告 `server-properties.capabilities`（只列已实现：`publisher_confirms`、`basic.nack`、`authentication_failure_close`）。
- 路由：queue 映射 destination `amqp/<queue>`，消费者用 `shared` 订阅（`join(shared, Queue, ...)` + claim/read/ack），同一队列的多个消费者获得竞争消费语义（每条消息恰好一个成员）。消费组以 `anchor => earliest` 诞生（RQ-01，2026-11-17）：先发布、后加入的消费者按入队顺序读完全部积压；`broker_subscription:join/7` 的新选项只影响实体诞生时的锚，MQTT `$share`/NATS queue group/exclusive 订阅保持 tail 锚不变。扫描按 destination 与 tenant 复合过滤，异租户记录只推进当前队列 cursor，绝不投递。
- `basic.get`（RQ-09，2026-11-17 随 RQ-01 解锁）：claim 一条就绪消息回 `get-ok`（delivery-tag 进入通道 unacked，可 ack），队列空回 `get-empty`；缺失队列 404。`get-ok` 使用标准字段顺序 delivery-tag/redelivered/exchange/routing-key/message-count，不包含 queue 字段；message-count 暂报 0。
- 手动 ack：`delivery-tag` → `{Ref, PartitionId, Offset, Generation}` 映射；队列删除/重建后旧代 consumer 与 delivery-tag 失效，不能读写新队列。未 ack 的投递在连接断开时 `release` 回池；`nack(requeue=true)`/`reject(requeue=true)` 立即释放并重新投递。

**能力矩阵行**（追加进 §2 末尾）：

```
| AMQP | 部分支持 | AMQP 0-9-1 子集：connection/channel 握手、`start-ok` 的 SASL/PLAIN 凭据（走统一身份表）+ capabilities 宣告、direct/fanout/topic/headers exchange 与 durable/internal/auto-delete 生命周期、exchange if-unused、queue declare/bind/unbind/purge/delete 与 durable/exclusive/auto-delete 标志、跨连接消费者计数、consume exclusive、queue if-unused/if-empty 与删除取消通知、basic.qos/consume/cancel/publish/deliver/ack/nack/reject/recover/basic.get、**publisher confirm**、**事务 publish/ack 缓冲与 commit/rollback**、**mandatory→basic.return**、**basic properties 全量往返**、**no-local**、字段表全类型、prefetch 限流、多通道隔离、协议错误可见（540/503/406/404）、**vhost 隔离**（配置白名单，未知 vhost 回 530；默认 `/` 存储路径不变）、**ACL 与队列租户隔离**：发布在落盘前预判全部绑定队列，订阅/get/purge/delete 按声明者租户与 ACL 判定；purge 持久化队列 cursor 并保留在途投递 | 无跨队列原子事务或崩溃可恢复事务日志；拓扑瞬态（重启不保留 exchange/queue/binding）；`queue.delete` 不删除底层 WAL 记录（RQ-12）；redelivered 位连接内跟踪（跨连接不携带）；心跳按 0-9-1 规则协商，双方均为 0 时关闭检测；未配 `require_auth` 时匿名连接按部署默认租户运行 | apps/broker_proto_amqp/test/、test/protocol-compatibility/amqp/ |
```

**已知限制（协议对端可观察，不是内部 TODO）**：

1. **拓扑瞬态**：exchange/queue/binding 存在 `amqp_topo` 的 ETS 中，broker 重启即丢失；消息体本身仍 fsync 到 `broker_queue`。v1 不承诺 durable queue 的元数据恢复（重启后 exchange/queue 需重新声明）。
2. **`queue.delete` 不删除底层 WAL 记录**（RQ-12）：删除会清理队列 cursor 与拓扑；同名队列重建后从 `earliest` 开始，旧记录仍可能被读取，需对新 cursor 执行 purge。
3. **事务不是跨队列原子事务**：单通道事务按操作顺序缓冲发布与确认，commit 逐条执行；没有覆盖多队列/多分区的原子提交日志，也没有崩溃后的提交结果恢复。后续操作失败时，先前操作可能已经生效，通道以 406 结束；未 commit 的缓冲随连接崩溃丢失。
4. **no-local 的持久化 publisher 身份不跨连接复用**：连接级 publisher 引用随消息元数据落盘，因此重启后同连接不可能存在；普通消费者与 `basic.get` 不受抑制。exchange auto-delete 已按最后绑定移除实现，但拓扑本身仍是瞬态结构（见限制 1）。
5. **redelivered 位连接内跟踪**：nack(requeue)/recover/消费者掉线释放后的重投，本连接内 redelivered=1；换连接消费时无法携带（需要队列级投递计数，随 RQ-01/RQ-02 里程碑落地）。
6. **vhost 是配置白名单，不是动态管理面**：`connection.open` 只接受启动配置中的 vhost；运行时新增/删除 vhost 需要修改配置并重启。vhost 隔离覆盖拓扑、消费者与消息存储 namespace，但拓扑本身仍为瞬态（见限制 1）。默认 vhost 的 `vh/` 队列名前缀保留给非默认 vhost 的存储 namespace，声明此类队列回 406。

**真实第三方客户端证据**（Gate S5「真实第三方客户端集成测试，无自编客户端互测」）：

- 套件在 `test/protocol-compatibility/amqp/`，用 **`github.com/rabbitmq/amqp091-go` v1.10.0**（S0.4 客户端矩阵指定的 AMQP 0-9-1 客户端）驱动真实的 `erl -noshell -s amqp_broker_boot run` broker 节点（ranch 临时端口、`port=>0`、WAL 后端、ext4 数据目录，启动路径与 `amqp_conn_SUITE init_per_testcase` 一致）。Go 程序只调用 `amqp.Dial` / `Channel` / `ExchangeDeclare` / `QueueDeclare` / `QueueBind` / `QueuePurge` / `Consume` / `Publish` / `Ack` / `Nack` / `Qos` 等公开 API，不手写线协议。
- **23/23 用例 PASS**（2026-11-29 在 192.168.10.26 隔离 worktree、OTP 29.1.2 / Go 1.26.10 下重跑 `_build/t15/amqp/run/report.json`）：`amqp-connect`、`amqp-pubsub`、`amqp-direct`（routing key 命中/不命中）、`amqp-fanout`（3 队列全收）、`amqp-topic`（`*` 单字、`#` 余下）、`amqp-headers`（`x-match=all/any` 与绑定参数路由）、`amqp-publish-missing-exchange`（发布到不存在 exchange 触发异步通道 404）、`amqp-competing-consumers`（两消费者 10 条各恰好一次）、`amqp-manual-ack`、`amqp-nack-requeue`、`amqp-unbind`、`amqp-queue-delete`（删除后 passive 失败）、`amqp-passive-missing`（不存在 exchange/queue 触发通道错误）、`amqp-prefetch-qos`（prefetch=1 一次一条）、`amqp-multi-channel`（两通道隔离）、`amqp-backlog-before-consume`（100 条先发后收且顺序一致）、`amqp-purge-counts`（ready 计数、在途 delivery-tag 保留、no-wait/空 purge 与 purge 后新消息）、`amqp-topology-flags`（全局消费者计数、声明等价性、if-unused、internal exchange 拒绝与 queue auto-delete）、`amqp-exclusive-topology`（队列 owner、exclusive consume 与断连清理）、`amqp-delete-cancels-consumer`（删除发送 `basic.cancel` 且消费通道保持打开）、`amqp-exchange-auto-delete`（最终成功解绑后删除）、`amqp-no-local`（同连接抑制、其他连接仍收到且 redelivered=false）、`amqp-transactions`（commit 可见、rollback 丢弃、事务模式持续）。
- **第二个独立客户端（2026-12-08）**：`test/conformance/amqp/external/` 用 **RabbitMQ 官方 Java 客户端 `com.rabbitmq:amqp-client` 5.38.0**（+ `slf4j-api` 2.0.17，JDK 单文件源码模式）驱动真实 listener 跑 **10 个契约 case**（连接/多通道、direct/fanout/topic、queue 生命周期与 404、ack 不重投、`nack(requeue)` 重投、publisher confirm、错误凭据 403、basic properties 全字段往返），随 `rebar3 ct` 自动发现，`java` 或 jar 缺失时 `{skip,_}`。**边界**：这不是 OASIS AMQP 官方套件、不是标准认证，也不替代上面 Go 的 23 例与仓内 CT；它只证明第二个厂商中立客户端家族对同一契约给出相同结果。**该套件发现并已修复一个真实缺陷**：服务端生成队列名（空名 `queue.declare`）旧实现用 `base64:encode/1`，标准 Base64 的 `+`/`/` 被 router filter 语法拒绝，broker 以 `406 {router_register,{invalid_filter,...}}` 拒绝自己生成的队列名（约 31% 概率）；现改用共享 `broker_core_encoding:base64url/1`，并由 `amqp_topo_SUITE:declare_queue_auto_generates_name` 的字符集断言钉住。

**证据**

| 层 | 用例 |
|---|---|
| AMQP 帧/字段表（`amqp_codec_SUITE`） | 15 例（S5 时点 14 例；S6 追加 `properties_roundtrip_with_ce_headers`；2026-11-17 全类型字段表改造后全绿）：帧往返、半帧、错误帧尾、方法、shortstr/longstr、bits LSB-first、重复 bit、字段表、嵌套表、空表、content header |
| AMQP 连接/通道（`amqp_conn_SUITE`） | **98 例（当前）**：S5 时点 14 例 + S7 凭据三例；2026-11-17 整改追加 14 例；S12-B 追加连接计数与准入闸门三例；随后补齐 backlog/basic.get/cancel/跨通道 claim/通道关闭重投与 ACL 发布订阅；2026-11-29 追加持久化 purge、队列租户隔离、删除/重建代际 fencing、`basic.get-ok` 严格线格式与故障回滚，以及 headers 路由、heartbeat 协商、缺失 exchange 404、recover requeue、拓扑标志、全局消费者生命周期、通道错误后禁止复活、cancel 释放后端成员、purge/get handler 代际 fencing、no-local 跨通道/跨连接与 basic.get 例外等回归；同日补齐 `tx.select/commit/rollback`、publish/ack 缓冲、confirm/tx 互斥、未 select 错误与 rollback delivery 恢复，并回归队列删除与轮询退休竞态下必须发送 `basic.cancel`；随后补上 vhost 拓扑/消息隔离、存储 namespace 碰撞防护与 `vh/` 保留前缀、未知 vhost 530 拒绝及非默认 vhost 独占队列 scoped 清理，合计 98 |
| AMQP 拓扑/消费者注册表（`amqp_topo_SUITE`） | **44 例（当前）**：exchange/queue 声明与绑定、四类 exchange 路由、租户隔离、durable/exclusive/auto-delete/internal 等价性、if-unused/if-empty、全局消费者计数、exclusive consume、auto-delete、连接清理、原子 guarded 删除、删除通知 registration fencing、消费注册代际校验、exchange auto-delete 最终解绑/剩余参数集/最后绑定队列删除，以及队列 incarnation、独占 owner 复核、声明/后端创建串行化与失败回滚 |
| 真实第三方客户端（`amqp_compat.py` + `amqp091-go`） | **23/23 PASS**（2026-11-29，192.168.10.26 隔离 worktree；见上） |

**实现期修复**（测试暴露的真实缺陷，已修）：

1. **握手返回值**：`send_start(rearm(St1))` 把 `{noreply, St}` 当成状态传给 `send_start/1`，导致 `send_frame/4` 收到元组；同时客户端先发的 8 字节协议头被当帧解析。改为先 `rearm` 等待协议头，`parse/2` 识别 `<<"AMQP",0,0,9,1>>` 后再发 `connection.start`。
2. **`reply_ok/5` 裸返回值**：`exchange.declare` 等路径直接返回 `#st{}` 而非 `{noreply, #st{}}`，连接进程以 `bad_return_value` 崩溃；逐个包成 `{noreply, ...}`。
3. **`basic.consume` 的 `badmap`**：一行遗留的 `maps:get(url, ensure_client(St), undefined)` 对 `#st{}` 做 `maps:get`，删除。
4. **正文分帧**：`send_body_frames/3` 对小于 frame-max 的正文仍用 `<<Chunk:Max/binary, Rest/binary>>` 强匹配，短正文崩溃；改为按长度判断。
5. **`connection.close` 解析**：`binary_part` 结果被当成二元组匹配，删除无用解析，直接回 `close-ok`。
6. **共享订阅跨队列串扰**：同一分区里不同 destination 的消息会被另一个 shared group 的游标扫到，导致 `ct.rr.miss` 收到本该只投给 `ct.rr.hit` 的消息、多通道互相串消息。修法：AMQP/NATS 适配器在 claim 后按 `Msg#broker_message.destination` 过滤，非本队列/本 subject 的 offset 直接 ack（跳过），不投递。MQTT 的 shared 路径本就用 `mqtt_filter:matches/2` 过滤，无需改动。
7. **`basic.qos` prefetch 未逐条生效**：一次 claim 最多 32 条，fold 内不检查 prefetch，prefetch=1 仍会一次投多条；改为按 `prefetch - 未 ack 投递数` 作为 claim 上限。
8. **`basic.get-ok` 多写 queue 字段**：真实 `amqp091-go` 在读取 get-ok 时等待 content header/body 并最终超时；CT 解析器也复制了同一错误。现按 AMQP 0-9-1 标准只编码 delivery-tag、redelivered、exchange、routing-key、message-count，并增加严格字节解析回归。
9. **`queue.purge` 不持久化**：旧实现仅 settle 内存 cursor，重启后 ready 消息复活。现按队列自有 cursor 记录逻辑 ACK 空洞，落盘后才回复；扫描/预检失败不改状态，非 RA 本地写失败回滚整个 cursor 快照，RA 模式保留已提交分区的进度。
10. **队列跨租户与删除后旧代投递**：拓扑改为记录声明者租户并在发布前预判全部目标；consumer/delivery-tag 绑定队列 generation，删除/重建后旧代不能重新加入或确认新队列记录。
11. **队列声明与并发生命周期竞态**：queue 声明/删除/purge/get-join 在 `amqp_topo` 串行器内复核存在性、incarnation、租户与独占 owner；声明与后端建组原子提交且只回滚本次新建拓扑，basic.get 同步校验后端 generation。通道因发布错误关闭后禁止重建，未打开的非零通道不再处理方法；`basic.cancel` 仅在无本地消费者和在途 delivery 引用时释放后端共享订阅成员。
12. **no-local 与混合消费者投递**：发布消息写入连接级 publisher 标识；共享 claim 增加 claimant-local offset 排除，抑制消息归还共享池且不占配额/水位，其他连接仍可领取。投递携带实际选中的 consumer tag 与其 `no_ack`，避免同通道多个消费者混用确认模式；`basic.get` 不应用 no-local。exchange auto-delete 只在真实绑定移除后触发，避免从未绑定或 unbind 未命中时误删。
13. **非默认 vhost 的队列清理 namespace 与拼接碰撞**：连接退出删除 exclusive/auto-delete 队列时，持久化订阅必须按 vhost 编码后的名字删除，不能沿用未加 vhost 前缀的队列名；否则旧订阅残留，同名新队列会读到旧消息。vhost 与队列名分别使用 URL-safe Base64 编码，防止 `a` + `b/q` 与 `a/b` + `q` 映射到同一存储名；默认 vhost 的 `vh/` 前缀保留并回 406。回归使用 `connection.close`/`close-ok` 后有界等待，避免把异步 `terminate/2` 清理误判为失败。

---

### 4.8 S5 追加（2026-11-09）：Kafka 适配器（`broker_proto_kafka`）

> **Kafka 复用 MQTT 的存储/路由路径**——Produce 经 `broker_queue:append_batch/3` 写入分区日志（fsync），同一 destination 的其它协议订阅者由 `broker_subscription` 唤醒；没有 Kafka 专属存储。反过来，MQTT/AMQP/NATS 发到 `kafka/<topic>` 的消息也能被 Kafka 消费者读到。

**协议范围（`apps/broker_proto_kafka/src/` 自实现 Kafka 线协议子集）**：

- 每个 API 只广告**真正实现的版本区间**（`{ApiKey, Min, Max}`；`ApiVersions` 自身报 0–3）：Produce **7–8**、Fetch 11、ListOffsets 5、Metadata **7–8**、OffsetCommit 7、**OffsetFetch 5**、FindCoordinator 2、JoinGroup 5、Heartbeat 3、LeaveGroup **2–3**、SyncGroup 3、InitProducerId 0、DeleteRecords **2**、ListGroups **2**、DescribeGroups **4**、DescribeConfigs **1**、CreateTopics **0**、DeleteTopics **0**、CreatePartitions **0**、DeleteGroups **0**、AlterConfigs **0**、ApiVersions 0–3。旧实现把 `min` 一律写成 0，等于承诺 0..max 全部支持，按区间挑版本的客户端（sarama 在 `V2_3_0_0` 下选 Metadata v7 / Produce v7 / LeaveGroup v2）第一条请求就被 `{unsupported_api, _}` 关连接；v7/v2 与 v8/v3 的差异是**尾部字段**（Metadata 无 `*_authorized_operations`、Produce 无 `record_errors`/`error_message`、LeaveGroup 只有 `throttle_time + error_code`），照高版本编码会多出字段、客户端把下一个分区读错位。管理面同理取**最后一个非 flexible 版本**（K-11）：v3+ 的 ListGroups、v5+ 的 DescribeGroups、v2+ 的 DescribeConfigs 都改用 compact 编码 + tagged fields，而本适配器整体停在经典编码。写类 Admin（K-11 增量 2）则一律取 **v0**：`CreateTopics` v1 起才有 `validate_only`、`DeleteTopics` v1 起才有 `throttle`、`AlterConfigs` v1 起才有逐配置 `op`、`DeleteGroups`/`CreatePartitions` 更高版加了 `timeout` 等字段，v0 是本适配器实现的最高非 flexible 版本，线上字段以 Apache Kafka 3.7 message JSON 为准。
- **topic 模型**：Kafka topic `t` 映射 destination `kafka/t`；Kafka 分区数 = `broker_queue` 分区数（`partitions` 配置）。Produce(p) 追加到 broker 分区 p，Fetch(p) 读 broker 分区 p 并按 destination 过滤。Metadata 对任意 topic 自动回全量分区（`auto.create.topics` 无需真实建 topic）。
- **单副本（replication factor = 1）**：本适配器是单节点实现，**不支持多副本 / ISR / leader 选举 / `leader-epoch-checkpoint`**（K-16 已确认永久不立项）。Metadata 对每个分区只回一个 leader（本节点）、`replicas=[本节点]`、`isr=[本节点]`，`high_watermark = last_stable_offset = log_start_offset = 逻辑尾`。需要多副本的部署不适用。
- **offset 语义**：broker 分区被多个 topic 共享，因此 Kafka offset 是「该 topic 在该分区内的记录序号」（从 0 起）。Produce 返回 `base_offset`，Fetch/ListOffsets 用同一换算；消费组提交的 offset 也是这个值。该 destination 相对逻辑 offset 由租户共享：异租户记录推进共享 offset 但不投递；payload 不跨租户，group/offset 状态按 `{Tenant, Group}` 与 `{{Tenant, Group}, Topic, Partition}` 隔离（ADR-036）。Fetch 的请求 offset 落在 `[logical_start, 逻辑尾]` 之外时回 `OFFSET_OUT_OF_RANGE(1)`（等于尾仍回空批 + error 0），让客户端能按 `auto.offset.reset` 重置而不是原地空转；`logical_start` 即 `log_start_offset`（保留前缀删除后不再为 0）。ListOffsets 的 `-2`/`-1`/`-3`/正时间戳分别映射 earliest / latest / 最大时间戳那条记录的 offset / 顺序上首条 `created_at >= ts`（无则 -1），其中 `-2` 返回 `logical_start`；2026-12-11 前只有 `-2` 与 latest 两种。
- **Fetch 长轮询（`max_wait`/`min_bytes`，2026-12-11）**：可读字节不足 `min_bytes` 时挂起请求直到新记录到达或 `max_wait` 到期（到期回当前已有数据，可能为空；`min_bytes = 0` 或分区错误立即应答）。挂起期间该连接**停止读取套接字**，从而不派发后续请求、响应顺序始终等于请求顺序（`inFlightRequests` 所需的 FIFO）；代价是一条挂起连接在 `max_wait` 内被占用（`max_wait` 上限 30s）。唤醒挂在 `broker_subscription` 的连接级投递信号上。增量 Fetch 会话（K-15，KIP-227）已按连接实现：`session_id`/`session_epoch`/`forgotten` 参与协商，见下文 §4.8「增量 Fetch 会话」。
- **逻辑 offset 索引（K-08，2026-12-12）**：`kafka_topic_index` 是 Kafka 适配器内的一个 gen_server，按物理顺序经 `broker_queue:read_from/3` **每个分区只扫一次**，为每个 `{Partition, Destination}` 维护已扫匹配计数（下一个逻辑 offset）与两张稀疏表：锚点（每 256 条匹配记 `Logical→Physical`，Fetch 定位用）与检查点（每 256 条物理记录记 `Physical→Count`，Produce 的 base offset 用）。Fetch 不再从物理 0 全扫；Produce 的 base offset 与 ListOffsets `-1`/`-2` 走 O(1) 计数，`-3`/正时间戳仍线性扫（无时间索引，非轮询路径）。索引**不改变可观察语义**（逻辑 offset 仍是 destination 相对、异租户推进不投递、越界仍回 1）。冷启动首查按块追赶（单次调用至多 `?DRAIN_CHUNK` 条），未追上时回内部 `{warming, P}`、该请求走旧全扫（答案不变）并让后台继续追，因此大日志冷启动不会阻塞共享索引进程；索引进程缺失或 `broker_proto_kafka.topic_index=false` 时整体回退全扫。索引在内存、重启后重建（一次 O(n)）；单进程串行；`advance_base/2` 为 K-10 截断预留（未实现前 base 恒 0）。
- **日志保留删除（K-10，2026-12-12/13）**：共享分区上 `wal_gc` 只有等订阅游标推进 `committed` 才回收前缀，纯 Kafka 分区从不推进，日志会无界增长。现由 `kafka_retention`（`broker_proto_kafka_sup` 子进程）按 `Cut = min(时间边界, SafetyCeiling, High)` 删物理前缀：`SafetyCeiling` 用**已落盘**的 `committed + 1`（不是内存游标，防崩溃回退），`SafetyCeiling = High`（无订阅游标）时才顺带推进 `committed`；删除顺序为「索引追平 → 持久化基准 → 推进 committed → 物理截断」。`DeleteRecords(21, v2)` 是**逻辑**删除：只推进该 topic 的 `DeleteFloor`、返回钳制后的 low watermark，不删物理文件；`-1`=高水位、越界钳制、单调。`log_start_offset`（ListOffsets `-2` 与 Fetch 应答）与 `FetchOffset < logical_start` 的 `OFFSET_OUT_OF_RANGE(1)` 随之生效。配置：`retention_ms`（0 关闭）、`retention_check_interval_ms`（60000）、`retention_enabled`（false，仅 `DeleteRecords` 逻辑下限仍生效）；`wal_gc` 的前置钩子在索引运行时**始终**安装（任何删除路径的安全网）。设计见 [`docs/design/k10-kafka-retention.md`](design/k10-kafka-retention.md)（D1–D8）。
- **只读管理面（K-11 增量 1，2026-12-13）**：`ListGroups(16, v2)` 列出本租户的组——**包括只有已提交位移、没有活跃成员的组**（状态 `Empty`），因为 `kafka_group` 的内存成员表看不见后者；无 admin 权限的组静默过滤（Kafka 也不报错）。`DescribeGroups(15, v4)` 回组状态（只有 `Empty`/`Stable`，本实现的 JoinGroup 是同步的，没有中间态）、成员列表、`client_id`/`client_host`（来自连接）与加入时的 `member_metadata`/`member_assignment` 原始字节（未 SyncGroup 时分配为空 bytes，不编造）；未知组逐组 `GROUP_ID_NOT_FOUND(69)`，`authorized_operations` 恒 -1。`DescribeConfigs(32, v1)` 回本适配器**真正遵守**的配置：topic 的 `retention.ms`/`cleanup.policy=delete`/`max.message.bytes`/`min.insync.replicas=1`/`num.partitions`，组的 `offsets.retention.minutes=-1`（无限期，位移只在 DeleteGroups 时丢）；每项 `config_source=4`（static broker config——本实现没有 dynamic config 子系统），Broker(4)/BrokerLogger(8) 等未建模类型回 `INVALID_REQUEST(42)` + 空列表。组类资源用**组自己的 destination** 做 ACL 判定（`kafka/#` 主题授权不会连带成组授权），拒绝回 `GROUP_AUTHORIZATION_FAILED(30)`；主题类仍回 29。设计见 [`docs/design/k11-kafka-admin.md`](design/k11-kafka-admin.md)。
- **写类管理面（K-11 增量 2，2026-12-13）**：五个写类 Admin 全部按 **v0** 实现（本适配器停在非 flexible 版本，v0 是各 API 的最高经典版本）。`CreateTopics(19, v0)` 是**目录注册**不是存储分配——topic 只是同一份物理日志上的命名视图，注册把 topic 名写入 `kafka_topics` 持久化注册表（先 tmp+fsync+rename 落盘再改 ETS），无 `validate_only`/`topic_id`（那是 v1+/v7+）。`DeleteTopics(20, v0)` 幂等：删已注册名与删从未注册的名字都回 0，**不删物理数据**（共享 WAL，物理删除只能按物理分区安全边界进行）。`CreatePartitions(37, v0)` 扩的是 **topic 的分区视图**不增物理分区，未注册 topic 回 `UNKNOWN_TOPIC_OR_PARTITION(3)`。`DeleteGroups(42, v0)` 删内存组状态并追加位移 tombstone（`kafka_offset_store` 的只追加日志新增 `delete_group/2`，last-write-wins 丢弃该组提交），未知组回 69、有活跃成员回 `NON_EMPTY_GROUP(68)`，ACL 走组命名空间拒绝回 30。`AlterConfigs(33, v0)` 只支持改 topic 的 `retention.ms` 覆盖（null 值=删除覆盖），接入 `kafka_retention` 的逐 destination sweep（`kafka/<topic>` 取该 topic 覆盖，无覆盖则全局默认；仅全局 `retention_ms > 0` 时覆盖生效）；无逐配置 `op`（v1+ 才有），应答不带 configs 列表。设计见 [`docs/design/k11-kafka-admin.md`](design/k11-kafka-admin.md)。
- **静态成员（K-12，KIP-394，2026-12-13）**：`JoinGroup v5` 的 `group.instance.id` 非空时作为实例稳定身份。协调器（`kafka_group`）在**组处于 `Stable`** 时把该实例的重加入当作**刷新**而非新成员——沿用当前 generation、分配与 leader，不开再平衡；同实例换了新 member.id（客户端重启、不持久化 coordinator 给的 id）则**就地接管**：成员表把旧 id 换成新 id，存储分配与 leader 一并迁移，generation 不变。实例冲突（新 join 的 member.id 与已持有该实例的旧 id 不同）时**fence 旧 id**：parked JoinGroup 直接回 `FENCED_INSTANCE_ID(73)`、parked SyncGroup 经连接进程异步回 73。`member_alive/2` 对静态成员**恒真**（不因 session 超时被扫），但 `close_member`（连接关闭）走 transient 路径**跳过静态成员**、`leave`（显式 LeaveGroup）走 permanent 路径**无条件删除**。JoinGroup v5 已广播（`?SUPPORTED` 广告 `JoinGroup 5`），无版本变更。设计见 [`docs/design/k12-kafka-static-membership.md`](design/k12-kafka-static-membership.md)。
- **`isolation.level` / `read_committed`（K-13，2026-12-13）**：Fetch 应答按请求 `isolation_level` 填稳定字段——`read_uncommitted(0)` 回 `last_stable_offset=-1` 与 `aborted_transactions=null`（Kafka 对该级不作稳定承诺）；`read_committed(1)` 回 `last_stable_offset=high_watermark` 与 `aborted_transactions=[]`（空数组）。因本适配器无事务（K-02 拒绝一切 `transactional_id`、K-05 仅连接内幂等），**每条已收记录即已提交**，故两级别返回的记录**逐条相同**——隔离级别只改「承诺」不改「数据」。错误应答仍用 `INVALID_LAST_STABLE_OFFSET(-1)`。ListOffsets 的 `isolation_level` 因无事务、`LATEST=HW=LSO` 语义等价而不改。设计见 [`docs/design/k13-kafka-isolation-level.md`](design/k13-kafka-isolation-level.md)。
- **消费 lag 观测（K-14，2026-12-13）**：两个面。**明细查询** `kafka_group:lag/3`（`all` 或 `[{Topic, [Partition]}]`）返回 `[#{topic, partition, committed, high, lag}]`，`lag = max(0, HW - committed)`，HW 取 `kafka_topic_index:count/2`（destination 相对逻辑尾）；未提交分区（`-1`）不出条目，索引 warming 有限重试后报 `undefined` 而非 0。查询在调用方进程跑，不进 `kafka_group` 的消息循环。**指标面**只加**单键无标签**的 `broker_metrics` gauge `kafka_consumer_lag_max`（全节点最坏 lag，`kafka_lag` 每 `lag_report_interval_ms` 默认 5000 刷新），符合 ADR-016 §16.2 的闭集约束；按组维度留在查询 API，不进 label。**ISR / under-replicated 不做**：单副本（replication factor 恒 1，K-16 永久不立项），没有副本可落后。设计见 [`docs/design/k14-kafka-consumer-lag.md`](design/k14-kafka-consumer-lag.md)。
- **增量 Fetch 会话（K-15，KIP-227，2026-12-13）**：Fetch v7 起的会话协商按连接实现（`#st.fetch_session`，每连接最多一会话，存 `#{id, epoch, partitions}`）。epoch 规则照 KIP-227：`-1`（FINAL）会话less 应答（`session_id=0`）并清会话、`0`+id 0 建会话（非零 id、epoch 记 0）、正 epoch 增量（`topics` 覆盖/新增、`forgotten` 移除）。**应答始终携带整个会话的分区集合**（即使请求只发 delta），未列出的分区用会话记住的 offset/`max_bytes`，这是增量会话正确性的核心。会话错误 `FETCH_SESSION_ID_NOT_FOUND(70)` / `INVALID_FETCH_SESSION_EPOCH(71)`：顶层 error 非 0、回空 topics、不 park，客户端复位后退回全量请求重连。分区数超 `max_fetch_session_partitions`（默认 10000）时会话less 应答并丢弃会话，绝不回错误分区集合（容量是内存边界不是正确性边界）。与 K-07 的交互：parked fetch 复用**已解析、已 resolve 会话**的 `plan`，唤醒直接 `continue_fetch/5`，不重放增量、不重复消费 epoch。设计见 [`docs/design/k15-kafka-fetch-session.md`](design/k15-kafka-fetch-session.md)。
- **协调器分片（K-17，2026-12-13）**：`kafka_group` 保留全部公开 API，内部改为**门面 + 路由器**：N 个 `kafka_group_shard` gen_server 按 `erlang:phash2({Tenant, Group}, N)` 各自负责一个不相交的键空间——成员、generation、assignment、join/sync waiter、rebalance/sweep 定时器以及**各自那一片已提交位移**。同组操作永远落同一分片（组内顺序/原子性不变），不同组可并行；一个组在 barrier 上被 park 的 JoinGroup 就 park 在拥有它的分片上，门面 `handle_call` 一律 `{noreply}` 从不阻塞，因此一个组的再平衡不卡住别的组。按组操作以 `gen_server:cast(Shard, {forward, From, Op})` 转发（携带**调用方** `From`，分片 `gen_server:reply` 直回调用方）；`list_groups`/`describe_groups`/`all_committed` 由门面阻塞扇出到各分片再合并（罕见的管理读，`describe_groups` 逐名路由、保持请求顺序）。位移日志由**门面独占打开**、只回放一次、按同一 `phash2` 切片下发（append 由单进程 `wal_writer` 串行化故跨分片安全；`close/1` 只有门面调，否则会关掉共享 writer）；分片 `start_link` 到门面、门面不 trap exit，分片崩则门面连带重启、丢失内存组状态而位移不丢。分片数 `broker_proto_kafka.group_shards` 默认 4；内省 `kafka_group:shards/0`/`shard_index/2`。设计见 [`docs/design/k17-kafka-group-shards.md`](design/k17-kafka-group-shards.md)。
- **记录**：RecordBatch v2（magic=2、CRC32C 覆盖 attributes 起至 batch 末尾）、单条/多条 record、同一 Produce record set 内的多个连续 RecordBatch、key、value、headers、timestamp；**压缩支持 gzip**（attributes 低 3 位 = 1，`zlib:gunzip` 解出内层 record；写入按明文存储，Fetch 重新编码为未压缩），snappy/lz4/zstd 等未实现类型回 `UNSUPPORTED_COMPRESSION_TYPE(76)` 而不是 `CORRUPT_MESSAGE(2)`。同一分区先全量预检事件策略与消息大小限制，再通过一次 `append_batch/3` 写入；逻辑 base offset 根据批量追加返回的物理 offset，在追加后只统计它之前的记录，因此并发 Kafka/其它协议写入、跨节点转发均不会重复或跳过逻辑 offset，普通失败也不会留下部分 Produce 批次。
- **消费组**（`kafka_group`）：FindCoordinator 指向本节点；JoinGroup 用 barrier 完成 rebalance（rebalance_timeout 兜底），SyncGroup 下发 leader 的分配，Heartbeat 维持成员，LeaveGroup 移除成员；offset 由客户端提交（`OffsetCommit`/`OffsetFetch`），不做服务端自动提交。带 generation/member 的提交必须命中当前成员与代数，旧代返回 `ILLEGAL_GENERATION`，未知成员返回 `UNKNOWN_MEMBER_ID`；未提交的 offset 返回 `-1`。协调器、pending SyncGroup 关联与 offset 状态均按认证租户隔离；Metadata/Fetch/ListOffsets/OffsetCommit/OffsetFetch 在解析 topic 前要求 consume ACL，null-topic OffsetFetch 只返回当前租户且 ACL 允许的 offset。
- **offset 持久化（2026-12-11）**：`OffsetCommit` 先以 `fsync` 追加到 `{broker_storage data_dir}/kafka_offsets/wal/-1` 的私有日志（`__consumer_offsets` 式的 `#broker_message{}` 记录），再更新内存 map；协调器重启时重放该日志、后写覆盖先写，因此已应答的位移不会再被重启清空。append 失败回 `UNKNOWN_SERVER_ERROR(-1)` 且不改内存，避免 `OffsetFetch` 读到未落盘的提交。该日志只追加、不压实（compaction 属 K-10）；后端配成 `broker_storage_memory` 时不具备跨节点重启持久性。
- **分配策略**：选**所有成员都支持**的 assignor（对成员协议列表求交集，空列表视为通配），优先保留现任协议；无交集时每个成员收到 `INCONSISTENT_GROUP_PROTOCOL(23)`，不把某个成员不认识的 assignor 强塞给它（2026-12-11）。
- **幂等生产者（`transactional_id = null`）**：批头的 `producer_id/producer_epoch/base_sequence` 被真正解析并按 `{ProducerId, Topic, Partition}` 维护最近 5 个批序列区间（键里带 topic，因为本适配器一个分区承载所有 topic）。`seq == last+1` 追加；`seq =< last` 且整个区间已追加过 → **回原 base offset、不重复写**（重试因此幂等）；区间太旧或 `seq > last+1` → `OUT_OF_ORDER_SEQUENCE_NUMBER(45)`；epoch 低于已见 → `INVALID_PRODUCER_EPOCH(47)`，更高则序列从 0 重开。带 `-1` 批头的批永不去重。整条请求先全量校验再追加，被拒请求不留半截前缀（2026-12-11）。**事务仍显式拒绝**：`InitProducerId`/`Produce` 对非空 `transactional_id` 回 `INVALID_TXN_STATE(48)` 且不写日志。

**能力矩阵行**（追加进 §2 末尾）：

```
| Kafka | 部分支持 | Produce/Fetch/Metadata/ListOffsets（`-2` 返回 `log_start_offset`）、经典消费组（FindCoordinator/JoinGroup/SyncGroup/Heartbeat/LeaveGroup）、OffsetCommit/OffsetFetch、RecordBatch v2（key/value/headers/timestamp、gzip）、多分区、`SaslHandshake`/`SaslAuthenticate`（SASL/PLAIN，走统一身份表）；**ACL（`broker_security:authorize/2`）**：produce/consume/admin 前置判定，拒绝用错误码 29（组类资源用 30）；**读侧租户隔离（ADR-036）**：destination 相对逻辑 offset 共享，异租户记录只推进 offset 不投递，group/offset/pending SyncGroup 状态租户私有；**逻辑 offset 索引（K-08）** + **日志保留删除（K-10）**：`log_start_offset`、`OFFSET_OUT_OF_RANGE(1)`、`DeleteRecords(21)`（逻辑下限）、时间/大小保留与 `kafka_retention` 安全截断；**只读管理面（K-11 增量 1）**：`ListGroups(16)`、`DescribeGroups(15)`、`DescribeConfigs(32)`；**写类管理面（K-11 增量 2）**：`CreateTopics(19)`（目录注册）、`DeleteTopics(20)`（幂等、不删物理数据）、`CreatePartitions(37)`（扩 topic 视图）、`DeleteGroups(42)`（位移 tombstone）、`AlterConfigs(33)`（topic 级 `retention.ms` 覆盖，接入 `kafka_retention` 逐 destination sweep）；**静态成员（KIP-394，K-12）**：`group.instance.id` 非空时作稳定身份——短暂断开或重启不触发再平衡、沿用原 member 与分配（同实例换新 member.id 时就地接管、分配与 leader 一并迁移），实例冲突 fencing 旧 id 回 `FENCED_INSTANCE_ID(73)`，静态成员豁免 session 超时扫、**`isolation.level`（Fetch 按级别填 LSO/aborted：read_committed=HW+空 aborted、read_uncommitted=-1+null）**、**消费 lag（K-14）**：`kafka_group:lag/3` 按分区出明细、`kafka_consumer_lag_max` 单键 gauge 报全节点最坏值、**增量 Fetch 会话（K-15，KIP-227）**：每连接一会话 + epoch 协商 + 70/71 复位 + 上限降级、**协调器分片（K-17）**：`kafka_group` 门面 + N 个 `kafka_group_shard` 按 `phash2({Tenant,Group},N)` 分片，按组操作异步转发（被 park 的 join park 在分片上、不卡其它组），位移日志门面独占打开/回放/切片下发 | 协调器只在本节点内分片（无跨节点协调）、offset 持久化但不压实、无事务（回 48，故 `read_committed` 与 `read_uncommitted` 数据等价、差异只在 LSO 与 aborted 字段）、消费 lag 指标面只有全节点最坏值（分组明细走查询 API，ADR-016 禁高基数标签）、ISR/under-replicated 因单副本永久不适用、幂等去重只在同一连接内有效、压缩仅 gzip（其余 76）、写类 Admin 已做（均 v0；CreateTopics 为目录注册非存储分配、DeleteTopics 不删物理数据、CreatePartitions 不增物理分区、DeleteGroups 追加 tombstone、每 topic `retention.ms` 覆盖仅全局 `retention_ms > 0` 时生效）、ListGroups v2 线上无组状态字段（须由 DescribeGroups 取）、组状态只有 `Empty`/`Stable`、静态成员不因 session 超时被移除（KIP-394：死静态成员钉住其分配，直到被同实例的新 join fence 或显式 LeaveGroup 移除；再平衡进行中的静态成员仍受再平衡超时约束）、DescribeConfigs 全是静态 broker 配置（Broker/BrokerLogger 类型回 42）、K-10 保留语义收窄（时间边界线性扫、整段回收、消费组位移不钉住、`DeleteRecords` 为 topic 级且 `topic_index=false` 时回 2）、逻辑 offset 索引为内存态（冷启动重建、时间戳 ListOffsets 仍线性）；TLS 由 S6 的 `broker_security_tls` 统一覆盖；未配 `require_auth` 时不带凭据的连接按部署默认租户匿名运行；共享高水位与活动信息不隔离，payload 隔离 | apps/broker_proto_kafka/test/、test/protocol-compatibility/kafka/ |
```

**已知限制（协议对端可观察，不是内部 TODO）**：

1. **索引是内存态，冷启动一次 O(n)**：`kafka_topic_index` 稳态只读新增记录，Fetch / Produce base offset / ListOffsets latest 不再随分区总量线性劣化；但进程重启后第一次查询要重建索引，期间该分区请求按块回退全扫（不阻塞共享进程）。索引单进程串行；时间戳 ListOffsets 仍线性扫。基准见 [`docs/benchmarks/2026-12-12-k08-topic-index.md`](benchmarks/2026-12-12-k08-topic-index.md)。
2. **WAL 批次不是崩溃事务**：普通校验/存储失败不会留下部分 Produce 批次，但 WAL 没有 commit/visibility 标记；进程在批量写入中途崩溃时，已写入前缀在恢复后仍可能可见。
3. **消费组 offset 已持久化，但日志不压实**：`kafka_group` 的 committed offsets 追加到 `broker_storage` 的私有 WAL 并在启动时重放，broker 重启后 `OffsetFetch` 仍可读回（2026-12-11 前是纯内存、重启清零）。位移日志只追加、无快照/compaction，长期高频提交会线性增长（属 K-10）。协调器已**在本节点内分片**（K-17：按 `{Tenant, Group}` 拆到多进程，不同组可并行，一个组的再平衡不阻塞别的组），但**仍是单节点**——多节点不共享 group/offset，也没有跨节点协调者选举。
4. **幂等去重仅连接内有效；事务显式拒绝**：`transactional_id = null` 的 `enable.idempotence=true` 客户端可连接并拿到 producer id，重试同一批会被识别并回原 offset（2026-12-11 前重复批次会静默重复写入）。但生产者状态在**连接进程**里，重连后客户端重新 `InitProducerId`、epoch 重置，因此**跨重连/跨节点不保证去重**。`InitProducerId`/`Produce` 对非空 `transactional_id` 回 `INVALID_TXN_STATE(48)`（2026-12-11 前是静默接受）。
5. **压缩仅 gzip**：`compression.type=gzip` 的生产者可用（解码后按明文存储，Fetch 重新编码为未压缩）；snappy/lz4/zstd 回 `UNSUPPORTED_COMPRESSION_TYPE(76)`（2026-12-11 前一律 `CORRUPT_MESSAGE(2)`）。官方客户端默认 none，故 12 例实测通过。
6. **管理面写类已支持（K-11 增量 2）**：`ListGroups`/`DescribeGroups`/`DescribeConfigs`（增量 1）与 `CreateTopics`/`DeleteTopics`/`CreatePartitions`/`DeleteGroups`/`AlterConfigs`（增量 2）均已实现（2026-12-13），写类全部按 **v0**。**边界**：CreateTopics 是目录注册非存储分配（topic 与物理分区多对一）；DeleteTopics 幂等且不删物理数据；CreatePartitions 只扩 topic 视图不增物理分区；DeleteGroups 追加 tombstone 而不回收位移日志空间（与 K-06 只追加限制同源）；每 topic `retention.ms` 覆盖只在全局 `retention_ms > 0` 时生效（`do_sweep/0` 全局 `=< 0` 直接返回），`Ms =< 0` 视为永不过期。**ListGroups v2 线上没有 `group_state` 字段**——那是 v4 才加的，而 v4 已是 flexible 编码；状态只能再发 `DescribeGroups` 取，这是所选版本的协议事实而不是实现缺口。`DescribeConfigs` 的每个值都是静态 broker 配置（`config_source=4`），组配置只读；Broker(4)/BrokerLogger(8) 类型回 `INVALID_REQUEST(42)`。SASL/PLAIN（`SaslHandshake` + `SaslAuthenticate`）已接入 `broker_security:authenticate_conn/1`，凭据与 MQTT 共用同一张身份表（`docs/security.md` §2.1）；TLS 已由 S6 的 `broker_security_tls` 覆盖（六协议统一开关）。未开启 `require_auth` 时，不带凭据的连接按部署默认租户匿名运行。
7. **Fetch 长轮询是「连接级阻塞」，非增量会话**：为保持同连接响应 FIFO，一个挂起的 Fetch 在 `max_wait` 内独占该连接（不读后续请求）；`max_wait` 被钳到 30s。**增量 Fetch 会话（K-15）已按连接实现**（每连接一会话 + epoch 协商 + 70/71 错误 + 上限降级），parked fetch 复用已 resolve 的 plan、不重放增量（见 §4.8 与 `docs/design/k15-kafka-fetch-session.md`）。生产者不 Fetch、消费者一次取一组分区，故实际影响有限。
8. **K-10 保留的语义收窄**：时间边界是**线性扫描**（K-08 无时间索引，按 `retention_check_interval_ms` 后台做，不在 Fetch 热路径）；磁盘在 segment 轮转后才**整段**释放（逻辑边界可到任意 offset，小分区长期不轮转则逻辑删除不等于立即省磁盘）；Kafka 消费组位移**不钉住**保留（D2 刻意：落后消费者收 `OFFSET_OUT_OF_RANGE` 需 reset，只有订阅游标经持久化 `committed` 钉住）；大小保留复用 `broker_storage.retention.max_bytes` 的**分区级**整段回收（不做 per-topic）；`DeleteRecords` 在 `topic_index=false` 时回 `UNKNOWN_SERVER_ERROR(2)`（下限无处落盘）；按 key compaction 永久不做（D8：共享 append-only WAL 无法改写、无 key 概念）。
9. **消费 lag 的指标面只有一个标量（K-14）**：`kafka_consumer_lag_max` 是全节点最坏值，不带 `{tenant, group, topic, partition}` 标签（ADR-016 §16.2 禁止高基数指标），因此它只能回答「有没有积压、最坏多少」，定位到具体组要走 `kafka_group:lag/3`。上报默认 5 s 一次，gauge 是上一 tick 的采样；detail API 是实时查询。索引暂时 warming 时该分区报 `undefined`、gauge 略过，不按 0 计。**ISR / under-replicated 指标永久缺席**：单副本、replication factor=1（K-16），没有副本落后状态。

**真实第三方客户端证据**（Gate S5「真实第三方客户端集成测试，无自编客户端互测」）：

- 套件在 `test/protocol-compatibility/kafka/`，用 **Apache `kafka-clients` 3.7.1**（S0.4 客户端矩阵指定的 Kafka 客户端，Java 17、离线 `~/.m2` 依赖）驱动真实的 `erl -noshell -s kafka_broker_boot run` broker 节点（ranch 临时端口、`port=>0`、WAL 后端、ext4 数据目录）。Java 程序只用 `KafkaProducer` / `KafkaConsumer` / `AdminClient` 的公开 API，不手写线协议。
- **12/12 用例 PASS**（`run/report.json`）：`kafka-metadata`、`kafka-produce-consume`、`kafka-batch-order`（20 条顺序）、`kafka-explicit-partition`、`kafka-key-roundtrip`、`kafka-headers`、`kafka-timestamp`、`kafka-acks-all-idempotent`、`kafka-beginning-end-offsets`、`kafka-consumer-group`（两消费者、6 条各恰好一次、2 分区）、`kafka-offset-commit`（提交 3、重启消费从 c3 继续）、`kafka-seek-replay`（seek 回放 3 条）。

**第二个独立客户端家族（2026-12-08，L3 外部 conformance）**：`test/conformance/kafka/external/` 用 **Go `github.com/IBM/sarama` v1.50.3**（依赖图钉死在 `go.mod`/`go.sum`，`GOPROXY=off` 离线可构建）驱动真实 ranch Kafka listener，**13/13 case PASS**，随 `rebar3 ct` 自动发现；`go` 缺失或离线模块缓存满足不了钉死的依赖图时整包 `{skip, _}`，`run.sh` 以退出码 2 表示 skip。13 个 case：metadata/分区、produce-consume、key、headers、连续 offset（0..9，newest=10）、tail consumer 只看新记录、单成员组、提交后恢复、两成员各拿一个分区（3/3 不重复）、LeaveGroup 后重新分配、SASL/PLAIN（正确口令通过 / 错误口令被拒）、压缩（gzip 生产→消费一致；snappy 必须被拒）、**幂等生产者（`Producer.Idempotent=true`，5 条 offset 0..4 无重复，2026-12-11）**。**该套件发现并已修复两处真实缺陷**：ApiVersions 的 `min` 撒谎（见上）与 Metadata/Produce/LeaveGroup 只有最高版本编码。**边界**：不是 `kafkatest`、不是标准认证，也不替代上面 Java 的 12 例与仓内 CT；`consumer_group_two_members` 按正常部署形态**每个成员一个 client**（两条连接）——sarama 的 `Broker.sendAndReceive` 在整条请求/响应期间持有连接锁，同一 client 内两个成员无法并发加入组，这是客户端库的连接级串行化；服务端这一侧保持响应按连接先进先出（Java `NetworkClient` 的 `inFlightRequests` 要求），不采用「挂起 join 先答复」的异步方案（实测会让随后的 `LeaveGroup` 抢在挂起 join 前发出，Java 客户端 `close()` 直接抛 `CorrelationIdMismatchException`）。

**证据**

| 层 | 用例 |
|---|---|
| Kafka 原语/RecordBatch（`kafka_codec_SUITE`） | 16 例（HEAD 14 + 本次 2）：uvarint/varint/varlong、string/bytes/array、compact 值、CRC32C 已知向量、批次往返、多记录偏移、多 RecordBatch 顺序解码、headers/timestamp、CRC 篡改检测、截断批次、空批次、**`nullable_bytes` 往返（`undefined`↔int32(-1) 哨兵双向，2026-11-29）**、**gzip 批往返与不支持压缩的 tagged error（2026-12-11）** |
| Kafka 连接/协议（`kafka_conn_SUITE`） | **89 例（当前）**：S5 时点 14 例；S7 追加 SASL/PLAIN 三例；S12-B 追加连接计数与准入闸门三例；随后追加 ACL 发布/消费、重复 SASL 认证、匿名身份 fencing、null-topic OffsetFetch 过滤、读侧租户隔离、多 RecordBatch Produce、OffsetCommit member/generation fencing，以及并发 Produce/共享队列追加与失败批次零前缀回归；2026-12-08 追加 4 例多版本守卫（ApiVersions 广告区间、Metadata v7 无授权操作尾、Produce v7 无 record_errors 尾、LeaveGroup v2 只回 throttle+error）；2026-12-11 追加 6 例批次 A（gzip 往返、压缩类型 76、事务 InitProducerId/Produce 回 48、Fetch 越界回 1、ListOffsets `-3`/正时间戳）与 2 例幂等去重（重试同批同 offset 且不重复写、epoch fencing 47 / 新 epoch 序列重开）与 3 例 Fetch 长轮询（有记录即唤醒、`min_bytes` 未达时到 `max_wait` 才回、`min_bytes` 已满足立即返回）与 1 例位移持久化（重启协调器后 `OffsetFetch` 仍回原值）；2026-12-12 追加 1 例 Fetch 走逻辑 offset 索引（`fetch_uses_the_topic_index`，断言 `lookups` 增加而 `scanned` 不变）；2026-12-13 追加 5 例只读 Admin（ListGroups 列本租户组且只有位移的组仍可见、DescribeGroups 报成员与元数据字节、未知组逐组 69、DescribeConfigs 报真正遵守的配置 + Broker 类型回 42、组配置 `offsets.retention.minutes=-1`）并把 ApiVersions 断言扩到 15/16/32；2026-12-13 追加 10 例写类 Admin（CreateTopics 注册/坏 rf/坏 rf=0/重复 36、DeleteTopics 幂等、CreatePartitions 扩展/未知 topic 回 3、DeleteGroups 删组+位移/拒非空 68、AlterConfigs 设 topic 保留覆盖/未知键回 40）并把 ApiVersions 断言扩到 19/20/33/37/42 区间；2026-12-13 追加 3 例增量 Fetch 会话（`fetch_session_incremental_delta_round_trip` 增删改与会话记住 offset、`fetch_session_errors_and_sessionless_fallback` 70/71/-1、`fetch_session_partition_cap_falls_back_to_sessionless` 上限降级，回滚 `kafka_conn.erl` 到 HEAD 三例全红）；2026-12-13 因 K-17（协调器改为门面+分片）套件仍 **89 例**，7 个直接读协调器内部状态的用例（`anonymous_sasl_cannot_replace_identity_with_pending_state`、`immediate_sync_success/error_discards_previous_generation`、`repeated_sasl_same/cross_tenant_preserves_groups_and_pending_sync`、`stale_sync_generation_does_not_consume_pending_correlation`、`static_membership_fences_a_parked_sync_with_73`）改经新增 `shard_groups/2` 读**拥有该组的分片**状态（首轮全量运行这 7 例以 `badmap {st,...}` 红，改后 89/89 全绿） | Kafka 逻辑 offset 索引（`kafka_topic_index_SUITE`） | **8 例（当前）**：交错 topic 各自逻辑 offset 连续、`count_before` 对齐物理边界、预热后只扫新增（用索引自身 `scanned` 计数断言）、随机 offset 与全扫逐条一致、异租户推进 offset 但不投递、`advance_base` 截断后 offset 不回退、冷启动按块返回 `{warming}` 后追赶完成，以及有界 Fetch 只读窗口（`fetched` 计数断言不重扫全分区）（2026-12-12） |
| Kafka 主题注册表（`kafka_topics_SUITE`） | **8 例（当前，2026-12-13 新增）**：注册后 lookup/list、重复注册回 `{error, exists}`、非法名（空/空格/控制字符）回 `{error, invalid_name}`、delete 幂等、`set_retention` 往返与清除、未知 topic set_retention 回 not_found、注册/删除重启后从 `<data_dir>/kafka_topics/state` 恢复 |
| Kafka 保留驱动（`kafka_retention_SUITE`） | **5 例（当前）**：时间边界截断、大小边界、消费组位移不钉住（SafetyCeiling）、`wal_gc` 钩子在索引前移 base、每 topic 保留覆盖钉住并释放截断点（K-11 增量 2，`per_topic_retention_override_pins_and_releases_the_cut`） |
| Kafka 消费组协调器（`kafka_group_SUITE`） | **27 例（当前）**：覆盖租户私有 group/offset、member/generation 范围下的 pending SyncGroup 关联、同组成员新 SyncGroup 清理旧关联与通知回显，以及 OffsetCommit 对旧代/未知成员的拒绝；2026-12-11 追加 2 例 assignor 投票（交集选择、无交集回 23）；2026-12-13 因 K-17 分片追加 3 例（`groups_spread_across_shards` 组覆盖所有分片索引且每分片恰好持有路由到它的组键、`suspending_one_shard_stalls_only_its_groups` `sys:suspend` 一个分片后其组 join 停摆而另一分片上的组 join+commit 照常、resume 后恢复、`list_and_describe_fan_out_across_shards` 跨分片 offset-only 组仍可见且 describe 正确），并把 3 处读内部状态的地方改为经 `group_state/2` 读拥有该组的分片；`KAFKA_GROUP_SHARDS=1` 复刻单进程串行行为时前两例红在 `length(Shards) >= 2`，默认 4 分片时 27 例全绿 |
| 真实第三方客户端（`kafka_compat.py` + `kafka-clients` 3.7.1） | 12/12 PASS（见上） |
| 外部 conformance（`test/conformance/kafka/external/` + `IBM/sarama` v1.50.3） | **13/13 PASS**，随 `rebar3 ct` 自动发现；每 case 独立 broker，工具链/离线模块缓存缺失时 `{skip,_}`（见上） |

**实现期修复**（测试暴露的真实缺陷，已修）：

1. **RecordBatch CRC 范围**：CRC32C 原先从 `leaderEpoch` 起算，官方客户端按「attributes 起至 batch 末尾」校验；编码/解码两端统一为 attributes 起。
2. **`decode_record_batches` 返回值**：改为 `{ok, Batches, Tail}` 以支持一个 Fetch 响应里的多个批次；空/`undefined` 回 `{ok, [], <<>>}`。
3. **JoinGroup v5 的 `protocolName`**：错误路径（`MEMBER_ID_REQUIRED`）也必须写非 nullable 字符串，否则客户端解析崩溃。
4. **单成员组 barrier 永不完成**：`begin_rebalance` 会把「刚加入的成员」也标成 `joined => false`；改为先启动 rebalance、再把调用者标 `joined => true`，并且先登记 waiter 再判 barrier。
5. **Heartbeat 的 `maps:find` 解构**：`{maps:find(...), Generation}` 里第一元素是 `{ok, Member}`，原模式 `{ok, M}` 永远不匹配，成员心跳触发 `case_clause`；改为 `{{ok, M}, _}` / `{{ok, _}, G}`。
6. **OffsetFetch 版本**：v7 是 flexible 编码，原实现按非 flexible 解码，客户端请求直接让连接进程 `badmatch`；广告版本降为 v5。
7. **ApiVersions 请求头**：v3 的 header 编码与其它 API 不同，强行解析 body 会崩溃；改为不解析 body，并按请求版本 v0/v1-2/v3 分别编码响应。
8. **Metadata 三元组**：topic 项为 `{Name, Partitions, Error}`，FT 里按二元组匹配导致 `badmatch`。
9. **Fetch 分区项**：v11 在 `high_watermark` 后还有 `last_stable_offset`、`log_start_offset`、aborted transactions、preferred read replica，再才是 records；补读这些字段。
10. **ListOffsets 分区项**：v5 的响应在 `offset` 后还有 `leader_epoch`，漏读会把后续字段错位。
11. **读侧跨租户泄漏与协调器串扰**：Fetch/OffsetFetch 等读路径现按 destination + tenant 复合过滤，异租户记录只推进共享逻辑 offset；group/offset/pending SyncGroup 关联按 tenant 隔离，pending key 同时绑定 member 与 generation，新的 SyncGroup 会清理同组成员旧关联。
12. **同一 Produce 丢弃后续 RecordBatch**：解码器原先只消费第一个批次并把剩余字节当 Tail，连接层又忽略 Tail；现递归解码完整 record set，codec 与真实 socket 回归验证多个批次按顺序持久化。
13. **OffsetCommit 缺少 fencing**：协调器原先不校验 member/generation，且缺失 offset 默认返回 0；现带成员身份的提交必须命中当前代，错误按分区返回 22/25，缺失 offset 返回 `-1`。
14. **Produce 并发 offset 竞态与部分前缀写入**：原先先扫描逻辑 offset 再逐条追加，并发请求会返回相同 base，后续记录校验失败也会留下已写前缀；现全量预检后单次批量追加，并按返回的首个物理 offset 在追加后计算逻辑 base，覆盖并发 Kafka、共享队列写入、转发和复制失败路径。
15. **ApiVersions 的 `min` 撒谎与「只实现最高版本」（2026-12-08，sarama 外部套件发现）**：`?SUPPORTED` 原为 `{Key, Max}` 且 `min` 一律 0，按区间协商的客户端会挑到没有 dispatch 的版本并让其关连接；此时只有 Metadata v8 / Produce v8 / LeaveGroup v3 有编码，而 v7/v2 的尾部字段不同。现广告 `{Key, Min, Max}` 三元组并给 Metadata 7|8、Produce 7|8、LeaveGroup 2|3 分别编码，`kafka_conn_SUITE` 新增 4 例钉住区间与两代尾部的字节差异（v8/v3 多出的尾字节被单独断言为「v7 解析后剩下的 8 / 6 字节」）。
16. **2026-12-11 批次 A：五项协议语义修正**（任务与判据见 [`docs/kafka-remediation-plan.md`](kafka-remediation-plan.md) K-01~K-04/K-09）：压缩解码按 attributes 低 3 位分派，gzip 用 `zlib:gunzip` 解出内层 record，未实现类型回 76（原先非 0 一律 `CORRUPT_MESSAGE(2)`，压缩生产者完全不可用）；`InitProducerId`/`Produce` 对非空 `transactional_id` 回 48（原先静默接受，事务语义落空）；Fetch 的 offset 在 `[0, 逻辑尾]` 之外回 1（原先永远 0，越界消费者原地空转）；ListOffsets 实现 `-3`（最大时间戳）与正时间戳（首条 `created_at >= ts`，无则 -1）（原先除 `-2` 外一律返 latest）；JoinGroup 的 assignor 改为全体成员交集（空列表通配）、优先保留现任协议，无交集给每个成员回 23（原先粘住旧策略或取第一个成员的第一个策略）。
    **证伪证据**：10 个新用例在旧实现上全部打红（`kafka_codec_SUITE` 2 例：`encode_record_batch/3` 的 `undef` 与非 tagged 的 `unsupported_compression`；`kafka_conn_SUITE` 6 例：压缩 76、事务 48、Fetch 越界 1、ListOffsets 期望值；`kafka_group_SUITE` 2 例：gen 2 仍回 `sticky`、无交集回 `{ok, range}`），在新实现上全绿；计数变化：codec 14→16、conn 50→56、group 16→18（合计 2898→2908）。
17. **1M 记录冷启动把整段 drain 放在单个 `handle_call`（2026-12-12，K-08 基准发现）**：索引首次查询会把整个分区扫完才回复；100 万条时超过 30s 的 `gen_server` 调用超时，且共享索引进程上的所有连接一起阻塞。现单次调用至多 drain `?DRAIN_CHUNK = 4096` 条，未追上回内部 `{warming, P}`、该请求回退全扫（答案不变），后台用自消息按块继续追（每条链上限 `?DRAIN_CHAIN_MAX = 32` 块，下一次查询再重启）。`kafka_topic_index_SUITE:cold_drain_reports_warming_then_catches_up` 把预算改回无限（旧行为）时打红：首查返回完整结果而非 `{warming, P}`。

---

### 4.9 S5 追加（2026-11-09）：Pulsar 适配器（`broker_proto_pulsar`）

> **Pulsar 复用 MQTT 的存储/路由路径**——Produce 经 `broker_queue:append_batch/3` 原子写入分区日志（fsync），订阅游标和消费者在 `pulsar_subscriptions` 中维护；没有 BookKeeper、没有 Pulsar 专属存储（ADR-006）。topic `t` 映射 destination `pulsar/t`，所有写入落在 broker 分区 0；对外 MessageId 是 destination 相对逻辑序号，与分区全局物理 WAL offset 通过增量扫描换算。

**协议范围（`apps/broker_proto_pulsar/src/` 自实现 Pulsar protobuf 线协议子集）**：

- 帧格式：`[total_size:32][command_size:32][BaseCommand][payload?]`；payload 段 `[16#0e01:16][crc32c:32][metadata_size:32][MessageMetadata][payload]`，CRC32C 覆盖 `metadata_size+metadata+payload`（已知向量 `crc32c(<<"123456789">>) = 16#E3069283`）。socket packet 与 command/metadata 长度上限固定为 5 MiB；零、越界、截断（包括 TCP 已交付外层帧但 command 体不完整）、uint64 溢出、非法 wire type/field number、已知字段 wire type 不匹配、空 payload 段与畸形嵌套 protobuf 均返回受控错误，连接关闭而不 crash；仅 SEND 与服务器 MESSAGE 可携带 payload 尾段，其它命令出现尾随字节时拒绝。
- 命令：CONNECT/CONNECTED、PARTITIONED_METADATA(+RESPONSE)、LOOKUP(+RESPONSE)、PRODUCER/PRODUCER_SUCCESS、SEND/SEND_RECEIPT、SUBSCRIBE、FLOW、ACK/ACK_RESPONSE、REDELIVER_UNACKNOWLEDGED_MESSAGES（negative-ack）、CLOSE_PRODUCER、CLOSE_CONSUMER、UNSUBSCRIBE、PING/PONG、GET_LAST_MESSAGE_ID(+RESPONSE)、SEEK、SUCCESS、ERROR；GetLastMessageIdResponse 按官方 field 1=`last_message_id`、field 2=`request_id` 编解码。
- **协议版本**：CONNECTED 广告 15；`PARTITIONED_METADATA` 回 `partitions=0`（非分区 topic），publish 或 subscribe ACL 任一允许即可查询；`LOOKUP` 在 publish 或 subscribe ACL 任一允许时返回 broker URL、Connect、authoritative、`proxy_through_service_url=false`（直连 broker）；TLS listener 返回 `pulsar+ssl://`，明文 listener 返回 `pulsar://`。
- **SEND**：单条与 batch 均经 `broker_queue:append_batch/3` 一次追加，逻辑 MessageId 按实际物理 offset 换算，批次 SendReceipt 返回批次最后一条；每连接缓存已扫描物理 frontier，后续 SEND 只增量扫描，读取失败时关闭连接而不发出可能错误的回执。batch 必须完整消费声明数量、非负 metadata/payload 长度且无尾随字节，否则返回错误并整批不追加；`num_messages` 受 `max_batch_messages`（默认 10000）限制。`SendCommand.highest_sequence_id` 使用官方 field 6（field 4/5 是事务 ID 高低位），去重高水位取命令序号、highest_sequence_id 与 batch 各项 sequence_id 的最大值。batch 拆分后每条记录按单条消息投递（投递元数据不声明 `num_messages_in_batch`，避免官方客户端把已拆分的普通 payload 当作 batch 解析），SingleMessageMetadata 未提供的可选字段继承外层值，已提供的 ordering key（field 7）与 partition_key_b64_encoded（field 6，保留显式 false）覆盖外层值。`MessageMetadata` 的 properties、partition_key、partition_key_b64_encoded、ordering_key、event_time、null_value、sequence_id、publish_time 与 batch 元数据入 `headers`/`proto_meta`，投递时回填。producer 按连接保留内存去重状态：重复序号只重放实际发布过的精确 `{SequenceId, EntryId, Highest}` receipt（batch 各项可非连续），不会把序号区间或 highest_sequence_id 缺口伪造为已发布；关闭后按 `{Topic, producer_name}` 的 SHA-256 摘要保留无明文身份的紧凑历史，同连接重建 producer 时上报 `last_sequence_id`。producer 创建要求 publish ACL，同连接活跃 producer 的 `{Topic, Name}` 不可重复，活跃与历史 producer 总数受 `max_producers_per_connection`（默认 1024）限制，活跃 topic/name 身份总字节数受 `max_producer_identity_bytes`（默认 1048576）限制；broker 重启后状态丢失。
- **Deadline**：`handshake_timeout_ms`（默认 5000）限制 CONNECT 前静默时间，`idle_timeout_ms`（默认 30000）限制已连接静默时间；CONNECT 前截止时间不因后续非法/未认证流量延长，CONNECT 后每个完整输入帧重新计时，设为 `infinity` 可禁用。`ack_timeout_ms`（默认 30000）到期后把未 ACK 消息移入重投队列，设为 `infinity` 可禁用。
- **订阅**（`pulsar_subscriptions`）：注册表以 `{Tenant, Topic, Subscription}` 为键，拥有 cursor（`scan`/`index`/`next`）、消费者集合、每消费者 flow permits、`unacked`、`redeliver` 与 ACK 超时 deadline 队列；`scan` 跟踪物理 WAL offset，`index` 跟踪租户共享的 topic 相对逻辑 offset。20 ms sweep（`sweep_interval_ms` 可配置为正整数，`infinity` 禁用周期调度）轮转订阅键，每次访问最多投递一条，前向读取分区、按 destination 与 tenant 复合过滤后投递；异租户记录推进共享 offset 但不投递。ack 从 `unacked` 移除；ACK 超时或 negative-ack 把指定 consumer 的未 ACK 消息移入 `redeliver`，negative-ack 空列表表示该 consumer 的全部 pending；消费者断开时其未 ack 消息进入 `redeliver`，重连后重投（durable 订阅）；非 durable 订阅在最后一个消费者断开后删除，避免空订阅泄漏。UNSUBSCRIBE 在 registry 内重新执行 consume ACL，删除订阅及全部消费者监控，并通知所有连接按旧 registration 集合移除本地 consumer 关系；延迟通知不会删除同 ID 的新 consumer incarnation。Exclusive 与其它类型互斥，Shared/Failover 类型不可在线变更；Failover 按 consumer id 确定性选举唯一 active consumer，active 断开后转移。SEEK 由独立 worker 异步执行，重置 cursor 并只轮换**其它** consumer 的 delivery registration，等待其它每个连接应用新 registration 后才返回 SUCCESS；发起 SEEK 的 consumer 被从订阅上摘除（订阅与 cursor 保留），适配器先回 SUCCESS、再发 `CommandCloseConsumer`（BaseCommand type 16），客户端按 Pulsar 握手重连并以同一 consumer id 重订阅，从 seeked 位置恢复派发；摘除期间订阅保留一个孤儿 monitor，连接未重订阅就断开时仍会清理非 durable 订阅；重订阅按 (连接 pid, consumer id) 只清掉自己那条，订阅被 unsubscribe 或非 durable 清理时孤儿 monitor 一并释放，不在长连接上累积；旧投递不会穿过 seek；轮换消息携带旧 registration，pending SEEK 使用含旧 registration 的唯一 token，延迟消息不能覆盖复用 consumer ID 或后续 SEEK。每次 SEEK 递增订阅 generation，成功与超时结果均带 generation 和实际 registration 集合；连接只在本地 pending token 未变化时应用结果，迟到的成功结果仍向客户端返回 SUCCESS，但不会覆盖更新代际。FLOW、ACK、negative-ACK、SEEK、unsubscribe 与 close 在 registry 内原子校验 ExpectedRegistration，旧 incarnation 的操作返回 ConsumerNotFound（13），不得变更复用同一 ID 的新 consumer。连接不在屏障期间阻塞，因此并发 SEEK 不会循环等待，同一连接尚未完成的 SEEK 返回 ConsumerBusy。屏障超时后 SEEK 已提交，因此仍返回 SUCCESS 并同步实际 registration，不再返回与已生效游标矛盾的错误码 5；参与者连接 DOWN 或 consumer 显式关闭时会从屏障移除，全部参与者完成后立即结束等待。unsubscribe 会结束对应 barrier 并向被取消的发起连接返回错误码 12。注册、投递、ack、negative-ack 与 unsubscribe 在 registry 内完成 consume ACL 判定；被拒消费者跳过，全部拒绝时回滚 cursor/permit/unacked 状态。FLOW permits 受 `max_flow_permits`（默认 10000）限制，每连接 consumer 数受 `max_consumers_per_connection`（默认 1024）限制，consumer 的 topic/subscription 身份累计字节数受 `max_consumer_identity_bytes`（默认 1048576）限制；registry 订阅总数受 `max_subscriptions`（默认 10000）限制，全部订阅的 topic/subscription 身份累计字节数受 `max_subscription_identity_bytes`（默认 16777216）限制，unsubscribe 或非 durable 订阅最后一个 consumer 移除时归还字节配额。registry 每次 sweep 总投递受 `max_deliveries_per_sweep`（默认 1024）限制，物理记录扫描与 ACK 超时操作分别受 `max_scanned_per_sweep`/`max_expirations_per_sweep`（默认各 1024）限制。注册表重启时旧连接通过 monitor 收到 `DOWN` 并关闭，避免继续向已丢失的游标发送命令；运行时关闭 consumer 以 owner PID 校验，旧连接清理不会误删重启后的同 ID 新消费者。ACK 超时 deadline 队列会丢弃 NACK/重投留下的过期表项，避免阻塞后续消息到期。ACK 失败返回带 `consumer_id`、`request_id`、`error` 与 `message` 的 `CommandAckResponse`，不再返回通用 `CommandError`。
- **InitialPosition**：`earliest` 从 0 开始，`latest` 从当前高水位开始。逻辑 ID 依赖完整物理历史；WAL 已截断且无法重建所需 topic 历史时，新建 earliest/latest 订阅返回错误，已有订阅停止后续投递，producer 无法可靠换算 MessageId/receipt 时关闭连接，绝不以零条历史继续分配 ID。

**能力矩阵行**（追加进 §2 末尾）：

```
| Pulsar | 部分支持 | 官方 Java Client 的 Connect/Lookup/PartitionedMetadata/Producer/Send（含 batch）/Subscribe/Flow/Ack/NegativeAck/Seek/Unsubscribe/Ping/GetLastMessageId；properties、key、event_time、sequence_id 与 producer 去重；handshake/idle/ACK timeout；CONNECT `auth_method_name`/`auth_data`（`token` 与 SASL/PLAIN，走统一身份表）；**ACL（`broker_security:authorize/2`）**：producer 创建与 send 均前置 publish ACL，lookup 允许 publish 或 subscribe；subscribe/seek/flow/ack/negative-ack/投递在 registry 边界复核 consume ACL，拒绝用错误码 4（`AuthorizationError`）；**读侧租户隔离（ADR-036）**：`{Tenant, Topic, Subscription}` 私有注册表，topic 相对逻辑 offset 共享，异租户记录只推进不投递；registration-reference/seek generation fencing 防止旧 consumer incarnation 或 seek 前投递穿越新状态，所有 consumer 变更操作原子校验 ExpectedRegistration；Failover 仅投递 active consumer；frame/packet 上限 5 MiB，畸形 protobuf/varint/batch 受控拒绝 | 无 BookKeeper/ledger（ADR-006）；无事务、无压缩、无 Key_Shared hash range、无 read-compacted、无 schema；压缩与 Key_Shared 显式返回 `UnsupportedVersionError`；TLS 由 S6 的 `broker_security_tls` 统一覆盖；订阅游标与 producer 去重状态内存态（重启重置）；未配 `require_auth` 时匿名连接按部署默认租户运行、全部写入分区 0；共享高水位与活动信息不隔离，payload 隔离 | apps/broker_proto_pulsar/test/、test/protocol-compatibility/pulsar/ |
```

**已知限制（协议对端可观察，不是内部 TODO）**：

1. **无 BookKeeper/ledger 存储**：消息仍在 `broker_queue`（ADR-006），Pulsar 的 ledger/entry 语义只是 topic 相对序号的映射；`GET_LAST_MESSAGE_ID` 基于当前分区高水位换算。
2. **订阅游标内存态**：`pulsar_subscriptions` 的 cursor/unacked 在 broker 重启后重置；durable 订阅的持久化尚未实现（S6 之后）。
3. **单分区**：所有 topic 都写入 broker 分区 0，`PARTITIONED_METADATA` 回 0；不支持分区 topic 的 per-partition lookup。
4. **无事务/压缩/Key_Shared/schema**：`num_messages>1` 视为 batch；压缩消息返回 `UnsupportedVersionError`（10）且不追加，Key_Shared subscribe 返回 `UnsupportedVersionError`（10）且不创建订阅状态；事务标记、hash range、schema 仍不支持。
5. **统一认证已接入 / TLS 已覆盖**：`CONNECT` 的 `auth_method_name`/`auth_data` 现在经 `broker_security:authenticate_conn/1` 校验（`token` 与 SASL/PLAIN 两种承载），租户来自匹配到的用户记录；TLS 由 S6 的 `broker_security_tls` 覆盖。未开启 `require_auth` 时匿名连接按部署默认租户运行，见 `docs/security.md` §2.1。
6. **WAL 截断后的逻辑历史不可重建**：topic 相对 MessageId 需要完整物理历史，截断导致无法可靠换算时 fail closed：拒绝缺少历史的新订阅、暂停已有订阅投递、关闭无法返回可靠 receipt 的 producer；不会复用旧 ID。恢复物理历史或显式重建订阅后才能继续。
7. **SEEK 使用「关闭 consumer → 客户端重连重订阅」握手（2026-12-08 起）**：SEEK 成功后订阅 cursor 重置到目标位置、发起 SEEK 的 consumer 被摘除，适配器先回 SUCCESS 再发 `CommandCloseConsumer`，客户端重连并以同一 consumer id 重订阅后从 seeked 位置继续派发。这是 Pulsar 的真实语义：`pulsar-client-go` 的派发器在发出 SEEK 后置 `isSeeking` 并暂停派发，只在 `reconnectToBroker` 里清除，因此旧实现的「原地重投」会让该客户端永久停在暂停态（`Seek` 返回 nil，随后 `Receive` 超时）。改为握手后，官方 Java 客户端（8/8，含 `pulsar-seek`）与 `pulsar-client-go`（12/12，含 `seek_replays_from_latest_acked`）均实测通过，见 `docs/todo.md`「当前真缺口」#10 的结案记录。

**真实第三方客户端证据**（Gate S5「真实第三方客户端集成测试，无自编客户端互测」）：

- 套件在 `test/protocol-compatibility/pulsar/`，用 **官方 Apache `pulsar-client` 3.3.1**（S0.4 客户端矩阵指定的 Pulsar 客户端，Java 17、离线 `~/.m2` 依赖）驱动真实的 `erl -noshell -s pulsar_broker_boot run` broker 节点（ranch 临时端口、`port=>0`、WAL 后端、ext4 数据目录）。Java 程序只用 `PulsarClient` / `Producer` / `Consumer` 的公开 API，不手写线协议。
- SEEK 将 earliest/latest 归一化为 0/高水位，跨连接屏障确认其它连接的 registration 后才返回 SUCCESS，随后发 `CommandCloseConsumer` 让客户端重连重订阅（订阅与 cursor 保留，发起 consumer 被摘除）；pending SEEK 拒绝同一 consumer 的 close/unsubscribe，worker 失败关闭连接，已排队但 worker 已死亡的 SEEK 在 registry 执行前拒绝且不改变游标；unsubscribe 通知按 incarnation 取消旧操作。negative-ack、ACK 超时和断线重投均递增 `redelivery_count`。
- **8/8 用例 PASS**（`run/report.json`）：`pulsar-produce-consume`、`pulsar-properties`、`pulsar-key`、`pulsar-batch`（3 条批量顺序）、`pulsar-ack-redelivery`（未 ack 关闭后重连重投）、`pulsar-seek`（seek earliest 回放）、`pulsar-unsubscribe`、`pulsar-producer-name`。

**第二个独立客户端家族（2026-12-08，L3 外部 conformance）**：`test/conformance/pulsar/external/` 用 **Apache 官方 `pulsar-client-go` v0.17.0**（依赖图钉死在 `go.mod`/`go.sum`，`GOPROXY=off` 离线可构建）驱动真实 ranch Pulsar listener，**12/12 case PASS**。执行模型与 MQTT/AMQP 外部套件一致：`pulsar_go_conformance_SUITE.erl` 每个 case 启一次真实内核 + 真实 listener（`port => 0`）+ 一个 Go 驱动进程（`--service-url` / `--case`）；`go` 缺失或离线模块缓存满足不了钉死的依赖图时整包 `{skip, _}`，脚本 `run.sh` 同样以退出码 2 表示 skip。

- 12 个 case（逐条对账本节契约）：`produce_consume`、`properties`、`key_roundtrip`、`batch_ten`（10 条 batch 顺序与 key）、`single_message_batch_framing`（见下条缺陷的客户端视角守卫）、`delivery_order`、`ack_then_no_redelivery`、`redelivery_after_close`（未 ack 关连接后重投且 `RedeliveryCount>0`）、`two_subscriptions_each_receive`、`explicit_producer_name`、`seek_replays_from_latest_acked`（ack 全部记录后 seek 回第一条，`CommandCloseConsumer` 触发重订阅并从该位置重放 3 条）、`compression_is_refused`（压缩 SEND 在窗口内从未成功）。
- **这套件发现并已修复一个真实缺陷**：`pulsar-client-go` 默认对**单条**消息也做批封装——`num_messages_in_batch = 1` 且 payload 包成 `[metadata_size][SingleMessageMetadata][payload]`。旧 `split_records/3` 对 `NumMessages = 1` 原样存储，于是整段封装字节（含 SingleMessageMetadata）变成消息值，任何消费者（包括 Java 客户端）读到的都是 `\x00\x00\x00\x16…` 而非业务字节。修复：`split_records/3` 对 `num_messages_in_batch = 1` **仅在整段严格解析成功时才拆包**，设置了计数但未用封装的客户端 payload 保持原样（`pulsar_metadata_round_trips` 钉住）；回归守卫生成存储 + 投递两面（`pulsar_conn_SUITE:single_message_batch_payload_is_unwrapped`）与客户端视角（本套件 `single_message_batch_framing`）。
- **这套件推动了 SEEK 的真实修复**：旧适配器在 SEEK 成功后原地重投，`pulsar-client-go` 的派发器因 `isSeeking` 永不清除而永久暂停（实测 `replay receive 0: context deadline exceeded`）。修复为 Pulsar 的「SUCCESS + `CommandCloseConsumer` → 客户端重连重订阅」握手（适配器只摘除发起者、保留订阅与 cursor），`seek_replays_from_latest_acked` 由红转绿；两个客户端语义细节记录在 case 注释里：`EarliestMessageID()` 带 partition -1 被非分区 consumer 拒绝，以及默认 `StartMessageIDInclusive=false` 会丢弃 seek 目标。Java 客户端 8 例（含 `pulsar-seek`）在同一修改后仍全绿。
- 边界如实：这**不是** Apache Pulsar 官方 conformance 工具，**不是**标准符合性认证，也**不替代** `apps/broker_proto_pulsar/test/` 的帧级/负向语义与 Java 客户端 8 例；压缩 case 只断言「6 s 窗口内从未成功」，因为 Go 客户端对 broker 的 `SEND_ERROR` 走重试而不把错误抛给调用方。

**证据**

| 层 | 用例 |
|---|---|
| Pulsar 编解码（`pulsar_codec_SUITE`） | **35 例（当前）**：CRC32C 已知向量、command_size 前缀、CONNECT/PRODUCER/SUBSCRIBE/SEND/ACK/SEEK 解码、payload 往返、空 payload 体往返、CRC 篡改检测、无 magic 旧格式、batch 负载、**batch 单消息空 payload 体（per-message 边界）**、MessageMetadata/SingleMessageMetadata 往返、CONNECTED 帧、ACK_RESPONSE error/message、negative-ack；新增 command/metadata 长度边界、完整外层帧截断拒绝、varint 截断/超长/uint64 溢出、fixed/length-delimited/精确 wire-type 校验、嵌套 command/property/MessageId 错误传播、直连 Lookup 标志与非 payload 命令尾随字节拒绝、SingleMessageMetadata field 6 缺省/显式 false/true 与 wire type 校验 |
| Pulsar 连接/订阅（`pulsar_conn_SUITE`） | **123 例（当前）**：S5 时点 16 例；S7 追加 token/SASL-PLAIN 三例；S12-B 追加连接计数与准入闸门三例；随后追加 ACL send/consume、租户私有订阅、共享 offset 过滤、注册/投递/ack 授权边界、consumer incarnation fencing 与全部拒绝时状态回滚回归；producer 去重/重建、handshake/idle deadline、ACK 超时、negative-ack、结构化 ACK 错误、压缩与 Key_Shared 显式拒绝；本轮追加 batch 最高序号去重、并发 batch 逻辑 ID、畸形 batch 原子拒绝、producer ACL/历史上限、publish-only lookup、真实 unsubscribe、订阅类型兼容、Failover active 投递、seek fencing、空 negative-ack、注册表重启关连接、FLOW 上限与 Pulsar 元数据往返；最终复核补充精确 receipt 区间、SEEK 异步全连接屏障与超时同步、并发 SEEK 无循环等待、ACK deadline 清理和 infinity 禁用、非 payload 帧拒绝、publish-only metadata、非 durable 断开清理及历史 producer 限额回归；独立复核补充 producer 身份字节上限、完整 command 帧截断关闭连接、base64 partition-key 往返、batch 单项 base64 标志覆盖、非连续 batch 序号精确去重、旧 SEEK registration 覆盖复用 consumer ID 的回归；独立复核补充并发 SEEK 代际隔离、旧 incarnation 的 ACK/FLOW/negative-ACK/SEEK/unsubscribe/close fencing、WAL 截断后 receipt 与订阅 fail closed、consumer/subscription 身份字节上限与配额释放、SEEK 超时返回已提交结果、屏障参与者 DOWN/close 修剪；本轮强化 batch 拆分投递与普通元数据往返，断言投递不携带 `num_messages_in_batch`；**外部 Go 客户端增量追加单条批封装解包（存储侧 payload 与投递侧元数据双断言）**；2026-12-08 SEEK 握手改造把 `seek/4` 助手改为消费 SUCCESS + `CommandCloseConsumer`、新增 `resubscribe/5,6`，12 个 seek 用例按握手改写，并追加 `seek_orphan_monitors_are_pruned_per_consumer`（孤儿 monitor 按连接 pid + consumer id 分账）与 `seek_detach_monitors_are_released_with_the_subscription`（订阅被删除时释放孤儿 monitor，不在长连接上累积） |
| 真实第三方客户端（`pulsar_compat.py` + `pulsar-client` 3.3.1） | 8/8 PASS（见上） |
| 外部 conformance（`test/conformance/pulsar/external/` + `pulsar-client-go` v0.17.0） | **12/12 PASS**，随 `rebar3 ct` 自动发现；每 case 独立 broker，工具链/离线模块缓存缺失时 `{skip,_}`（见上） |

**实现期修复**（测试暴露的真实缺陷，已修）：

1. **ranch 过滤 `packet` 选项**：`ranch_tcp` 的 `disallowed_listen_options` 含 `packet`，accept 出来的 socket 是 raw；在 `pulsar_conn` 的 handshake 分支对 accepted socket `setopts([{packet,4}])` 后再 arm。
2. **简单命令缺 `command_size` 前缀**：`{packet,4}` 只补外层 `total_size`，Pulsar 还需要 `[command_size][BaseCommand]`；统一由 `frame/2` 加前缀。
3. **`SendReceipt.message_id` 字段号**：在 field 3（field 2 是 sequence id），解码时误读 field 2 导致把整数当嵌套消息；改为按字段位置读取。
4. **`PRODUCER_SUCCESS.schema_version`**：pulsar-client 3.3.1 解码时把 field 4 视为 required，未设置即抛 `IllegalStateException`；现在总是发送空 bytes。
5. **LOOKUP `proxy_through_service_url`**：置 true 会让客户端把返回 URL 当代理并反复 lookup；直连 broker 必须为 false。
6. **record 状态被当 map**：`pulsar_subscriptions` 的 `maps:get(subs, St)` 对 `#st{}` record 调用会 `badmap`；改为 `St#st.subs`。
7. **投递返回嵌套 state**：`{noreply, send(Frame, St)}` 而 `send/2` 已返回 `{noreply, St}`，导致 state 被包成 `{noreply, St}`；改为直接返回 `send(...)`。
8. **投递查找 consumer**：连接侧 consumers 以 `{ConsumerId, RequestId}` 为键，投递处理却用裸 `ConsumerId` 查，永远 miss；改用 `find_consumer/2`。
9. **负 int64 varint**：`MessageId.earliest/latest` 的 `-1` 是 10 字节补码 varint，解码成无符号大数；`message_id_fields/1` 现按 int64 符号扩展。
10. **partition_key 丢失**：投递 metadata 未回填 key；append 时把 `partition_key` 存入 `proto_meta`，投递时写回 `MessageMetadata`。
11. **读侧跨租户与旧 consumer incarnation 投递**：订阅注册表改为 `{Tenant, Topic, Subscription}` 私有，扫描按 destination + tenant 过滤并共享 topic 相对逻辑 offset；registry 在注册、投递与 ack 边界复核 consume ACL，并用 registration reference fencing，防止断连重连后的旧 consumer 收到新 incarnation 的投递。
12. **并发 SEEK 结果覆盖新 registration**：SEEK 改为异步 worker + 订阅 generation + 连接 pending token 双重校验；迟到成功不再回滚更新代际，所有 consumer 变更 API 在 registry 内原子校验 ExpectedRegistration。屏障超时返回已提交的 SUCCESS，参与者 DOWN/close 时修剪等待集合，避免提交游标后误报失败。
13. **WAL 截断导致逻辑 ID 复用**：物理扫描严格验证 offset 连续性，不再把被 `read_from/3` 向上夹取的截断区间视为空历史；无法换算时订阅/producer fail closed。consumer 与 registry 订阅身份另加累计字节配额，删除订阅时归还。
14. **已拆分 batch 被误声明为一条 batch**：投递元数据携带 `num_messages_in_batch=1` 时，官方 Java 客户端会对已拆分的普通 payload 再执行 batch 解析并丢弃消息；现投递单条记录时省略该字段，连接回归同时覆盖 batch 拆分投递与普通元数据往返。
15. **单条消息的批封装被当消息值存储**（外部 `pulsar-client-go` 套件发现）：Go 客户端默认对单条消息也做批封装，`num_messages_in_batch=1` 且 payload 为 `[metadata_size][SingleMessageMetadata][payload]`；`split_records/3` 旧实现按 `NumMessages = 1` 原样存储，导致所有消费者读到的是封装字节而非业务字节。`split_records/3` 现对 `num_messages_in_batch = 1` 尝试单条批解析，**仅当严格解析成功且整段被消费**时拆包（内层 metadata 的可选字段覆盖外层），否则保持裸 payload（有客户端只置计数不用封装，`pulsar_metadata_round_trips` 钉住该分支）；守卫见 `pulsar_conn_SUITE:single_message_batch_payload_is_unwrapped` 与外部套件的 `single_message_batch_framing`。

---

### 4.10 CloudEvents Binding 现状（S5–S7 口径，S8-C 追加 MQTT-SN 行）

ADR-020 冻结了 MQTT 的 Binding 细节（`mqtt_user_properties` 通道）。S6 补齐其余五个协议的 **Binary Mode**，统一采用协议中立的头通道（S8-C 的 MQTT-SN 只能走 Structured，见下表的 S8-C 行）：

> payload = 事件数据字节；上下文写传输协议的元数据字段，键名统一为 `ce-<属性名>`
> （`ce-specversion`、`ce-id`、`ce-source`、`ce-type`、可选属性与 `ce-<扩展名>`），
> `datacontenttype` 写 `content-type`。所有键落在 `#broker_message.headers`，
> 因此同一事件可以不重算映射地在协议之间转发。

| 协议 | Structured Mode（事件 JSON 在消息体） | Binary Mode（上下文 → 协议元数据） | 说明 |
|---|---|---|---|
| MQTT | ✅ 正向 + 反向 + 损失报告 | ✅ 仅 MQTT 5（`ce-*` User Properties）；3.1.1 返回损失清单 | `broker_event_binding`，§4.3。`ce-` 前缀是本 Broker 方言，官方 MQTT 5 Binding 要求属性名**不带前缀**（见下表） |
| WebSocket | ✅ payload 逐字节透传 | ✅ 应用帧顶层 `ce-*` 键 + `content-type`；投递帧原样回传 | `broker_event_binding:to_headers/3` |
| NATS | ✅ payload 逐字节透传 | ✅ `HPUB` 头块 `ce-*`；投递用 `HMSG`（客户端须在 CONNECT 声明 `headers: true`，否则退化为 `MSG` 并丢失属性） | NATS 2.2 headers |
| AMQP | ✅ payload 逐字节透传 | ✅ basic properties 的 `headers` table 放 `ce-*`，`content_type` 放 `content-type`；投递写回 properties | AMQP 0-9-1 |
| Kafka | ✅ payload 逐字节透传 | ✅ Record Headers 放 `ce-*`；投递写回 Record Headers | Kafka 0.11+ record batch |
| Pulsar | ✅ payload 逐字节透传 | ✅ Message properties 放 `ce-*`；投递写回 properties | Pulsar 2.10+ |
| MQTT-SN（S8-C） | ✅ payload 逐字节透传（payload 原样进 `broker_message.payload`） | **❌ 不可表达**：1.2 的 PUBLISH 只有 flags / topicIdType / topicId / msgId / data，没有任何用户元数据槽位，`mqtt_sn_conn` 构造的消息 `headers` 恒为 `#{}` | `mqtt_sn_conn.erl:1087`；与 MQTT 3.1.1 的区别是后者还能返回损失清单，MQTT-SN 连承载损失的字段都没有 |

**统一策略执行**：六个协议在写入前都调用 `broker_event:apply_policy/1`（默认 `pass_through` 为 no-op）。S8-C 的 MQTT-SN 也调用同一个 seam（`mqtt_sn_conn.erl:1027`），因此 `required` / `validate_if_present` 策略对它是生效的——但 MQTT-SN 表达不了 Binary Mode，只能靠 Structured Mode（payload 自描述）判定；拒绝按 MQTT-SN 自己的「无通用错误通道」语义表达：QoS 1 回 PUBACK `NOT_SUPPORTED`，QoS 0/2/−1 静默丢弃（QoS 2 不发 PUBREC 迫使客户端重试）。拒绝路径按协议各自的错误语义表达：MQTT 5 → `0x83`；WS → `{"op":"error","code":"cloudevent_rejected","reason":"…"}`；NATS → `-ERR` 并断开；AMQP → channel error 406；Kafka → `INVALID_RECORD`（87）；Pulsar → SendError（`ERROR_UNKNOWN`）。

**已声明的非无损点**（`report/5` 的 `losses` 必须被调用方读取）：

- Binary Mode 的扩展属性值被序列化为文本；`data` 若是 JSON 对象则变为序列化字节。
- NATS 客户端未声明 `headers` 时，`ce-*` 全部丢失；这是协议能力限制，不是静默丢弃（适配器在 CONNECT 后按 `headers_cap` 决定 MSG/HMSG）。
- AMQP 0-9-1 的 `basic.publish` 没有逐消息否认；策略拒绝表现为 channel error 406，客户端必须重新打开 channel。

「逐字节透传」意味着：一个合法的 Structured CloudEvents JSON 通过这五个协议（加上 MQTT-SN）发布再消费，**字节不变**（因此 `id`/`source`/`type`/扩展都保留）。

> **S7 结案（2026-11-10）**：上面是统一 `ce-*` 头通道的现状，**不是**各协议官方 Binding 的逐字实现。逐协议的官方条文核对结论已写入 `docs/roadmap.md` §9.1（Gate S7 第 3 项已勾选），要点：

| 协议 | 官方规范要求 | 与本节实现的关系 |
|---|---|---|
| MQTT 5 | §3.1.3.1 属性名 **MUST 不加前缀**（`specversion`、`id`…）；`datacontenttype` → `Content Type` | 我们用 `ce-*` 前缀，**非逐字** |
| MQTT 3.1.1 | §1.3 内容模式**恒为 structured**，无 binary mode | 我们的 structured 合规；binary 是额外扩展（有 `losses` 报告） |
| WebSocket | §1.3 恒 structured + §1.5 `Sec-WebSocket-Protocol: cloudevents.json` 子协议协商 | 我们的 WS 是并列的自有协议，**未实现**官方绑定 |
| NATS | §3.1.3.1 前缀 `ce-`；§3.1.3.2 值 **MUST** percent-encode | 键名一致，**缺 percent-encoding** |
| Kafka | §3.2.3.1 前缀 **`ce_`（下划线）** | 我们用 `ce-`，**非逐字** |
| AMQP | 只有 **AMQP 1.0** 规范（`cloudEvents_`/`cloudEvents:` 前缀，application-properties） | 我们是 0-9-1 + `headers` table，**规范不覆盖** |
| Pulsar | 官方 bindings 目录**无此文件** | 无官方 Binding |

结论：统一 `ce-*` 头通道**是本 Broker 的项目定义**，六个协议共享它以保证跨协议零重映射转发；逐字实现各协议官方绑定**不立项**（与统一通道互斥，且会破坏既有真实客户端套件）。上表的差异是显式声明的，不是待办遗漏。本节的等价映射与非无损点继续有效，不因结案而改写。

> **W3C trace context（README §10.2）**：`traceparent` / `tracestate` 与 CloudEvents 属性共用同一张 `headers` map，但键名独立（无 `ce-` 前缀），由 `broker_event_trace` 在 `broker_event:apply_policy/2` 上统一校验与门控。WS/NATS 的白名单头通道只在开启传播时放行这两个键；AMQP/Kafka/Pulsar 全量透传 headers，也由同一 seam 在 `off` 时剥离；MQTT 5 走 ADR-020 的 User Property 通道，`mqtt_conn_fsm` 入站把这两个键提到 `headers`、投递时回填，同样受 `off` 门控（3.1.1 无此通道）。安全边界见 `docs/security.md` §5.1。

---

### 4.11 S8-C 追加（2026-11-10）：MQTT-SN 1.2（`broker_proto_mqtt_sn`）

**是什么**：MQTT-SN 1.2（MQTT for Sensor Networks，UDP 上的 MQTT）网关。默认 **UDP 1884**（MQTT 1883 的邻居），CT 与兼容性套件都用 `port => 0` 让内核分配。实现的是**完整 1.2 语义**，不是「MQTT 的 UDP 转发壳」：27 种报文、QoS −1/0/1/2、Will、Retain、三种 TopicIdType、休眠与唤醒、网关发现。

**为什么不是一个 UDP socket 一个进程**：UDP 没有连接，一个网关只有**一个** socket 服务所有客户端。`gen_udp` 用 `{active, 100}` 保证 reader 可读且邮箱有界，会话按 `{IP, Port}` 索引、`client_id` 在 CONNECT 时绑定；会话回包走同一个 socket 句柄（UDP 会话没有自己的 socket 可发）。同 `client_id` 从新端点重连 = takeover，且**不发布 Will**（客户端没死，它搬家了）。

**为什么不复用 `mqtt_conn_fsm`**：FSM 的整个连接生命周期（半开、按 socket 接管、broker 重启后按持久会话恢复）在 UDP 上不适用——这里没有「连接」可丢；入站解码也不是字节流而是数据报。复用只会把两套生命周期缠在一起。会话只复用**下层**：`broker_subscription` / `broker_queue` / `broker_router` / `broker_retain`，投递走与其它协议相同的 `{broker_deliver, ClientId, MaxQoS, Refs, {P, O, Msg}}`。

**ACL（`broker_security:authorize/2`）**（2026-11-27）：会话内发布（`publish_allowed`）与订阅（`subscribe`）在落盘/注册前各判一次 `authorize`，目的地取 topic 名/filter，拒绝用 MQTT-SN 自身的 `not_authorized`（发布回 PUBLISH-拒绝、订阅回 SUBACK 非 0）并 inc `authz_failures`；**无会话的 QoS −1 发布**（predefined/short topic、listener 进程直接 live push）也过 `authorize(publish)`——无会话发布是匿名发布，`deny` 姿态下丢弃、不落盘，与会话内路径一致（见 QoS −1 行）。DTLS（SN-01）握手身份即 principal、ACL 真正生效；明文 UDP `principal` 恒 `undefined`，仅 `deny` 姿态拒匿名 datagram（与 CoAP 同口径）。MQTT-SN 此前**无 ACL 测试用例**，本接入同时补上第一条（`stateless_publish_is_refused_under_deny`）。2026-11-27 第二批：`mqtt_sn_conn_SUITE:refused_subscribe_returns_a_code_and_keeps_the_session` 钉住「被拒订阅回非 0 且会话存活」——会话内所有订阅拒绝分支此前把 `suback/6` 的裸连接状态当 gen_server 回调返回值、致连接在拒绝瞬间崩溃，现统一 `{noreply, …}`；`mqtt_sn_dtls_SUITE:named_principal_subscribe_and_publish_are_acl_gated` 钉住 DTLS 命名主体在 `deny` 下订阅回非 0（不注册）、发布不投递，`allow` 下放行（会话内 ACL-deny 的首个正/负控协议级证据）。

| 能力 | 状态 | 说明 |
|---|---|---|
| 报文集 | 已支持 | 27 种全实现：ADVERTISE/SEARCHGW/GWINFO、CONNECT/CONNACK、WILLTOPICREQ/WILLTOPIC/WILLMSGREQ/WILLMSG、REGISTER/REGACK、PUBLISH/PUBACK/PUBREC/PUBREL/PUBCOMP、SUBSCRIBE/SUBACK、UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT、WILLTOPICUPD/WILLTOPICRESP/WILLMSGUPD/WILLMSGRESP |
| 两种长度头 | 已支持 | 首字节 `<256` 即总长（含头）；否则首字节 `1` + 2 字节大端总长。三字节头要求 `Len >= 4`、单字节头要求 `Len >= 2` |
| QoS −1 | 已支持 | 线上是两位 `3`；不进会话状态、不产生 ACK、不重放。**无会话也受理**：只有 predefined/short topic 可用，在 listener 进程里 live push，不落盘。无会话发布是匿名发布，**同样过 `authorize(publish)`**：`allow`/规则列表下放行、`deny` 姿态下丢弃（不落盘）+ inc `authz_failures`，与会话内发布的 `not_authorized` 拒绝一致（2026-11-27） |
| QoS 0 | 已支持 | 不走日志（与 MQTT 一致），休眠期间**丢弃**（能力矩阵如实声明，不是缺陷） |
| QoS 1 / 2 | 已支持 | 与 MQTT 同序：`append(fsync)` → `retain(sync)` → ACK → dispatch（ADR-018 §18.2）；QoS2 走 PUBREC/PUBREL/PUBCOMP。下行未 ACK 窗口 `max_inflight`（默认 20），满则暂不发，下一次 PINGREQ 从 cursor 重试 |
| Retain | 已支持 | SUBACK 之后重放；retained 存储是 `broker_retain`，与其它协议共享 |
| Will | 已支持 | CONNECT 的 Will 位置位 → WILLTOPICREQ/WILLTOPIC/WILLMSGREQ/WILLMSG；`WILLTOPICUPD`/`WILLMSGUPD` 更新。异常死亡才发布，takeover 与 clean DISCONNECT 不发布；**DTLS 传输断开也视为异常死亡（Will 触发）** |
| Will Delay | 已支持 | v1.2 §5.4.4 `will_delay_interval`（2 字节秒，**仅当 Will 置位时**出现在 Duration 与 ClientId 之间；Will=false 无此字段，保持现有客户端线形）。异常断连且 delay>0 时 conn 把 Will 上交 listener 而非立即发；listener 持 `deferred_wills` 表、自臂 timer 到期发布，同 ClientID 重连（CONNECT 时 cast 取消）即撤销。delay=0 维持立即发。**秒级精度**（timer 毫秒驱动）；延迟 Will 与内存 Will 同姿态——**不跨 broker 重启** |
| TopicIdType | 已支持 | **predefined**（`predefined_topics` 配置一次、全局只读、启动即校验 0/0xFFFE/0xFFFF）；**normal**（每客户端独立、双向 REGISTER：SUBACK 分配一个给订阅方，客户端 PUBLISH 前先自己 REGISTER，网关下行遇到客户端未知 topic 时先发 REGISTER 再 PUBLISH）；**short**（两字符名字**就是** id，不分配；非恰好 2 字节直接拒绝，不存成客户端永远叫不出名字的 filter） |
| topic id 上限 | 已支持 | `max_topic_ids_per_client`（默认 1024）；上行超限回错误码，**下行超限即断开会话**——网关自己编不出合法 PUBLISH，不能假装成功 |
| 休眠 / 唤醒 | 已支持 | DISCONNECT(duration) = detach：保留订阅与 cursor，不新建缓冲；`PINGREQ(client_id)` 从**新端点**唤醒并追赶积压（端点 rebind）。休眠登记上限 `max_asleep_clients`，超限按正常断开并计数（`mqtt_sn_sleep_denied`），不静默丢弃 |
| keepalive | 已支持 | 每会话两个 timer：1.5× 静默发 PINGREQ 探测，2× 未响应判死并 detach（`mqtt_sn_keepalive_timeout`）。**没有逐报文重传 timer**：MQTT-SN 只有客户端的 DUP 位是诚实的重传信号 |
| 网关发现 | 已支持 | SEARCHGW 恒回 GWINFO；`advertise_interval_ms > 0` 时按间隔广播 ADVERTISE 到 `advertise_address`:`advertise_port`（默认 `{255,255,255,255}`:1884——**目的地是客户端监听端口，不是本监听器端口**） |
| 认证边界 | 显式失败 | MQTT-SN 1.2 的 CONNECT **没有用户名/密码字段**。`broker_security:auth_required/1` 对 `mqtt_sn` 恒 `false`（不在 `credential_capable/0`），这对认证是对的、对配置是错的：部署若要求所有 listener 出示凭据，必须被告知这个 listener 做不到。`broker_proto_mqtt_sn_app` 因此直接读 `require_auth` 原始列表，命中 `mqtt_sn` 就**拒绝启动监听器**并返回 `{require_auth_unsupported, mqtt_sn}`，不静默忽略。见 `docs/security.md` §2.2 |
| 指标 | 已支持 | 新增三个封闭集 key：`mqtt_sn_sleep_denied`、`mqtt_sn_keepalive_timeout`（counter）、`mqtt_sn_asleep`（gauge，由 listener 维护 delta，会话死亡也归零） |

**证据**：

| 类型 | 位置 | 规模 |
|---|---|---|
| CT 套件（字节级自测） | `apps/broker_proto_mqtt_sn/test/mqtt_sn_codec_SUITE.erl` | **40 例**：27 种报文往返、两种长度头边界、保留位/保留类型号/截断/尾随字节的拒绝路径、QoS −1 的两位 `3`、PUBLISH 短 topic 的 2 字节 binary |
| CT 套件（topic id 表） | `apps/broker_proto_mqtt_sn/test/mqtt_sn_topics_SUITE.erl` | **21 例**：predefined 校验与保留 id、normal 双向分配与耗尽、short 的两字符约束 |
| CT 套件（真实 UDP） | `apps/broker_proto_mqtt_sn/test/mqtt_sn_conn_SUITE.erl` | **34→35 例（当前 `all()` 实测）**：CONNECT/CONNACK、clean session teardown、三种 topic id、QoS −1/0/1/2 双向、UNSUBSCRIBE、retained 重放、Will vs. takeover、休眠 + 新端点唤醒 + 积压、keepalive 判死、SEARCHGW/ADVERTISE、坏数据报丢弃、`require_auth` 拒绝启动、**无会话 QoS −1 发布在 `deny` 姿态被拒**（2026-11-27）、**被拒订阅回非 0 且会话存活**（`refused_subscribe_returns_a_code_and_keeps_the_session`，2026-11-27）、**多延迟 Will 先最近者先发并补挂**（`will_delay_fires_the_nearest_first_and_re_arms_for_the_rest`，2026-11-28：两个不同 `Will Delay Interval` 的延迟 Will 叠放，`nearest_due_ms/2` 只对最近到期的上膛、fire 后重挂到幸存者，两个变异——`min`→`max` 与扫描后不重挂——各自只打红本例）、**休眠中 QoS 0 发布丢失而 QoS 1 积压后唤醒送达**（`sleep_drops_qos0_but_delivers_qos1_after_wake`，2026-11-28：`enter_sleep/1` 明确声明 QoS 0 "never entered storage"——休眠中 QoS 0 发布经 PINGREQ 唤醒后不在积压中；`enter_sleep` detach 变异与 `catch_up` 页读取变异各自只打红本例）、**休眠容量上限拒绝第二个睡眠者**（`sleep_cap_denies_the_second_sleeper`，2026-11-28：`max_asleep_clients=1`，第一个睡眠者占槽、第二个被拒（conn 以 `normal` 停止而非假装睡眠），被拒者 PINGREQ 收到 DISCONNECT 0（§6.13），第一个正常唤醒；两个变异——`sn_sleep` 无条件 grant 与无条件 deny——各自只打红本例）、**休眠超时使会话过期**（`sleep_expires_the_session_if_the_client_never_wakes`，2026-11-28：睡眠 1 秒后从不唤醒，`sleep_expired` 以 `normal` 停止（无 Will）、listener 遗忘会话，之后 PINGREQ 收到 DISCONNECT 0（§6.13）；两个变异——`sleep_expired` 不停止与 `enter_sleep` 不上膛定时器——各自只打红本例）、**休眠计数游标 `mqtt_sn_asleep` 跨睡眠→唤醒闭环不变**（`sleep_asleep_gauge_tracks_the_census`，2026-11-29：申请睡眠时 census +1、PINGREQ 唤醒时 −1，断言回到起始值；两个变异——grant 时漏 `gauge_add(mqtt_sn_asleep, 1)` 与 `release_sleep` 漏 `gauge_add(mqtt_sn_asleep, -1)`——各自只打红本例） |
| 真实第三方客户端 | `test/protocol-compatibility/mqtt_sn/`（`mqtt-sn-tools` **0.0.7**，pinned `a1dd870`） | **10/10** 第三方用例：connect、QoS0、QoS1、client REGISTER、**gateway 下行 REGISTER**（wildcard 订阅 + 先 REGISTER 再 PUBLISH）、short topic、predefined topic、retain、sleep disconnect、QoS −1 无会话发布 |

**该套件抓到的真实缺陷**：首次运行 10 例全红（`Failed to connect`）。`mqtt_sn_codec` 把 CONNECT 的 Will / CleanSession 读在 bit 7 / 6（MQTT 3.1.1 的 CONNECT 布局），而 MQTT-SN 1.2 §5.4.4 定义在 **bit 3 / 2**——`mqtt-sn-tools` 发 `0x04` 表示 clean session，于是每个合规客户端都被判 `{reserved_bits, 0x04}`。编解码两侧均已修正，`mqtt_sn_codec_SUITE` 增加两例钉死工具真实发出的字节。这类缺陷**不可能**由自编客户端发现（两侧用同一份错误布局即可互相通过）。

**已声明的限制 / 边界**：

- **无 DTLS**：本阶段只跑明文 UDP；DTLS 列为后续待办（设计 §1.2）。**S11-C 之后**「明文且没有 TLS 路径」不再由 MQTT-SN 独占——CoAP 的明文 UDP listener（5683）同样如此（CoAP 另有 `coaps` DTLS-PSK 方向，见 §4.24.8）；QUIC 的 14567 也只把 `tls.enabled` 当证书来源，但它强制 TLS 1.3。
- **无 Forwarder Encapsulation**（1.2 §5.5）与串口桥：设计 §1.2 明确不做。
- **休眠期 QoS 0 丢弃**：QoS 0 从不进存储，睡眠期间无处可取；要「一条不丢」就用 QoS 1/2。
- **第三方客户端覆盖不到三处**：`mqtt-sn-tools` 0.0.7 **无 QoS 2 代码路径**、**无 Will 选项**、其 PINGREQ 不带 client id（无法按名唤醒休眠会话）。这三项只由 `mqtt_sn_conn_SUITE` 覆盖，Gate 文本单列，不以「第三方全绿」含混带过。
- **每客户端 normal topic id 是私有的**：订阅方 SUBACK 拿到的 id 在发布方的表里毫无意义——这是协议本身的性质，不是实现取巧；发布方必须先自己 REGISTER。

---

### 4.13 S8-B 追加（2026-11-10）：MQTT over WebSocket（`broker_proto_mqtt_ws`）

> 编号说明：§4.11 是 S8-C（MQTT-SN，已落地），§4.12 是 S8-D（MQTT over QUIC，已落地），本节按 S8-B 执行计划落在 §4.13。

**是什么**：MQTT 3.1.1 §6 / MQTT 5.0 §6 定义的 MQTT over WebSocket。同一条 `mqtt_conn_fsm`（与 1883 明文 MQTT、打开 `tls.enabled` 后同一端口的 TLS MQTT 完全同一份代码）跑在 RFC 6455 **binary** 帧里；WebSocket 只当字节管道，协议语义、QoS、会话、retain、Will 全部由 MQTT 引擎负责。默认端口 **8083**，TLS 跟随 `broker_security.tls.enabled`（wss）。

**为什么不并进 8080**：`broker_proto_ws`（S5）是 Broker 自己的 JSON/binary 消息 API，与标准 MQTT over WebSocket 的应用协议完全不同。合并会让 S5 已钉死的线上字节行为与 MQTT 客户端需求互相牵制，因此是两个 app、两个端口。

| 能力 | 状态 | 说明 |
|---|---|---|
| RFC 6455 握手 + 子协议协商 | 已支持 | 只在 `Sec-WebSocket-Protocol` 命中 `mqtt` / `mqttv3.1` / `mqttv3.1.1` 时升级；缺失或不匹配 → **HTTP 400** |
| URL path | 任意 | 协议规定的是子协议不是路径；`/`、`/mqtt`、`/ws/x` 都可（客户端库的 path 与部署约定一致即可） |
| 报文与帧对齐 | 无要求 | 一个报文可跨多个帧（交 FSM 的 `buf` 重组）；一个帧可含多个报文（逐条处理） |
| 数据帧类型 | 仅 binary | text 帧 → close **1003**，不把其 payload 当 MQTT 字节 |
| 控制帧 | 已支持 | ping → pong、close 回 close 后断开；与 MQTT keepalive 相互独立 |
| 帧大小上限 | 已支持 | `max_frame_bytes`（默认 16 MiB）；超限 → close **1002**（`ws_frame` 对每个 decode 错误统一 1002）。报文级上限仍是 `mqtt_max_packet_size` |
| MQTT 3.1.1 / 5.0 | 已支持 | CONNECT/CONNACK、PUBLISH 双向 QoS0/1/2、SUBSCRIBE/SUBACK、UNSUBSCRIBE、PINGREQ/PINGRESP、DISCONNECT、retain、Will、持久会话与离线追赶、takeover 全部复用 FSM |
| TLS（wss） | 已支持 | 与其他 listener 同一开关；`mqtt_ws_conn` 显式完成 `Transport:handshake/2` |
| 背压 | 刻意缺省 | `mqtt_transport_ws:arm_once/1` 是 no-op，WS 层每帧后自行 re-arm；`max_inflight` / `receive_maximum` 是唯一窗口控制 |
| `permessage-deflate` | **不支持** | 设计 §2 明确排除；客户端提出该扩展时得到的是未压缩连接 |
| MQTT-SN / QUIC | 不在本节 | 分别见 S8-C（§4.11）与 S8-D（§4.12） |

**证据**：

| 类型 | 位置 | 规模 |
|---|---|---|
| CT 套件（字节级自测） | `apps/broker_proto_mqtt_ws/test/mqtt_ws_conn_SUITE.erl` | **19 例**（子协议协商 + 两条 400 拒绝、CONNECT、QoS1/QoS2 双向、retained 后到订阅、跨帧、单帧多报文、WS ping/pong、text→1003、client close、超长帧、任意 path、Will、wss、明文 TCP 打 wss 端口） |
| 真实第三方客户端 | `test/protocol-compatibility/mqtt_ws/`（paho-mqtt **2.1.0**，`transport="websockets"`） | **8/8** 第三方用例：connect、QoS0/QoS1/QoS2 往返、retain、Will、MQTT 5.0、非根 path |
| 传输探针（**非**第三方证据） | 同上脚本的 `ws-raw-framing` | 1 例：跨帧重组 + text 帧 → close 1003；报告内 `third_party: false`、`client: "raw-socket-probe"` |
| 回归（顺带修复） | `apps/broker_proto_ws/test/ws_conn_SUITE.erl` | 新增 `wss_is_served_when_tls_is_enabled`；撤掉 `ws_conn` 的 `Transport:handshake/2` 该例必 FAILED（已实测） |

**已声明的限制 / 边界**：

- **子协议是硬门槛**：没有 `Sec-WebSocket-Protocol` 的握手被 400 拒绝，不「猜」对方是 MQTT。浏览器随手连的 WebSocket 因此不会被当成 MQTT 连接。
- **无 `permessage-deflate`**：MQTT over WebSocket 的压缩扩展未实现，带宽敏感部署需在客户端关闭该扩展。
- **背压按帧而非按报文**：一个超大帧会一次性交给 FSM；窗口控制仍靠 `max_inflight` / `receive_maximum`，与 TCP 传输一致。
- **帧上限与报文上限是两个旋钮**：`max_frame_bytes`（WS 层）与 `mqtt_max_packet_size`（MQTT 层）分别生效，调小前者不会改变 MQTT 报文的法定上限。

---

### 4.12 S8-D 追加（2026-11-11）：MQTT over QUIC（`broker_proto_mqtt_quic`）

**是什么**：OASIS MQTT TC 的 [MQTT over QUIC — Single Stream Mode（Committee Note Draft 3）](https://github.com/oasis-tcs/mqtt/) 实现。规范的核心只有一句：**MQTT 报文零改动**，整条 MQTT Network Connection 走**一条客户端发起的双向流**。所以本仓库没有为它写第二个 MQTT 引擎——`mqtt_conn_fsm` 与 1883 / 8083 是同一份代码，`mqtt_transport_quic` 是第三个传输实现（TCP/TLS → WebSocket → QUIC）。默认 **UDP 14567**（EMQX 的 QUIC 惯用端口，便于对照）。

**与前三节的差别在哪**：QUIC 上「流关闭」不等于「连接关闭」（CN Draft 3 §2.1）。客户端关掉流只结束这条 MQTT 连接，它可以在同一条 QUIC 连接上新开一条流重新 CONNECT。因此比 TCP 多一个进程层次：listener → acceptor → 每连接一个 `mqtt_quic_conn`（拥有连接句柄）→ 每流一个 `mqtt_conn_fsm`。分层细节见 `docs/architecture.md` §3.12。

**构建门控**：`quicer`（msquic + quictls 的 NIF）是 `quic` profile 的依赖，默认 `rebar3 compile/ct/release` 完全不拉它；`broker_proto_mqtt_quic` 在默认 profile 里照常编译、照常启动，只是没有 listener。手工打开会得到 `{error, quicer_not_available}`（`optional_applications => [quicer]`）。

| 能力 | 状态 | 说明 |
|---|---|---|
| MQTT 3.1.1 / 5.0 | 已支持 | 同一份 `mqtt_conn_fsm`：CONNECT/CONNACK、PUBLISH 双向 QoS0/1/2、SUBACK、UNSUBSCRIBE、PINGREQ/PINGRESP、DISCONNECT、retain、Will、持久会话与离线追赶、takeover |
| ALPN | 仅 `mqtt` | CN Draft 3 §2.1 唯一值。客户端带别的 ALPN → 握手失败（`{error, transport_down, #{status := alpn_neg_failure}}`），不静默降级 |
| 传输 | 强制 TLS 1.3 | QUIC 没有明文模式。证书取自 listener map 或 `broker_security.tls`；都没有 → listener 拒绝启动 `{quic_requires_tls, Key}` |
| 单流模式 | 已支持 | 一条客户端发起的 bidi 流承载整条连接；`peer_unidi_stream_count => 0`，服务端不发流 |
| 流关闭 ≠ 连接关闭 | 已支持 | 同一条 QUIC 连接上开新流 = 新 MQTT 会话（`a_new_stream_on_the_same_connection_is_a_new_session`） |
| 流信用 | 建连时一次性授予 | `max_streams_per_conn`（默认 4）= **同一连接上的重连次数**，不是并发流数；quicer 0.4.12 运行期补信用无效（实测），超出后新流不到达并记 `quic: stream credit exhausted` |
| 会话状态 | 与 1883 同域 | client id 全局唯一，QUIC 与 TCP 同 id 是 takeover；订阅/游标/retain 全部复用 `broker_subscription` / `broker_queue` / `broker_retain` |
| 背压 | 按流 | `arm_once/1` = `quicer:setopt(Stream, active, once)`；`max_inflight` / `receive_maximum` 仍是窗口控制 |
| 0-RTT early data | **不支持** | CN 里的可选项，本轮不接收 |
| 多流模式 | **不支持** | EMQX 私有扩展，不在规范里 |
| datagram / unidi 流 | **不支持** | 非单流模式语义 |

**证据**：

| 类型 | 位置 | 规模 |
|---|---|---|
| CT 套件（传输契约，纯函数） | `apps/broker_proto_mqtt_quic/test/mqtt_quic_transport_SUITE.erl` | **13 例**：`decode_msg/2` 的 binary/atom 分派、按 stream 匹配、关闭类事件归一、`send`/`arm_once`/`close` 在缺 NIF 时的明确错误 |
| CT 套件（listener） | `apps/broker_proto_mqtt_quic/test/mqtt_quic_listener_SUITE.erl` | **config 4 例**（无证书拒绝、证书来自 `broker_security.tls`、默认值、默认不监听）+ **quic 6 例**（临时端口、ALPN `mqtt` 握手、非 `mqtt` 被拒、真实 CONNECT→CONNACK、**PINGREQ 不是协议错误**、同连接新流 = 新会话）。默认 profile 只有 config 组；`rebar3 as quic ct` 才展开 quic 组 |
| 真实第三方客户端 | `test/protocol-compatibility/mqtt_quic/`（EMQX `emqtt` **1.16.1** + `quicer` 0.4.12，ALPN `mqtt`） | **8/8**：connect、QoS0、QoS1、QoS2、retain、Will、MQTT 5.0、持久会话续连。被测节点**只**起 QUIC listener，端口是内核分配的临时 UDP 端口 |

**`emqtt` 的能力边界（Gate 文本必须照实写）**：`emqtt` 的 QUIC 支持是 EMQX 侧的**实验特性**——它按 `peer_bidi_stream_count => 3`、`active => 1`、异步发送工作；公开 API **没有流级关闭**（`close/1` 会连连接一起关），因此「关掉流、在同一条连接的新流上重新 CONNECT」这半边断言在本仓库的 CT 里（raw `quicer` + 同一引擎），不在第三方驱动里。同理，0-RTT 与多流两边都没有实现，第三方套件也不声称覆盖。诚实的结论是：**一个独立客户端的实验性 QUIC 路径在本 Broker 上跑通上述 8 个用例**，而不是「MQTT over QUIC 对所有客户端互通」。

**顺带修掉的两个真实问题**（都写在代码注释里，撤掉修复即复现）：

1. `arm_once/1` 曾写 `setopt(Stream, active, 1)`。quicer 把整数 active 当 `{active, N}`（multi 模式），收满 N 条后向 owner 发 `{quic, passive, Stream, undefined}`——FSM 不认识它，**每读一个报文记一条 `unexpected event` 并 `protocol_errors` +1**。改用原子 `once` 后消失，回归断言是 `a_pingreq_is_not_a_protocol_error`（报文本身在坏版本里照常回，只能对计数器断言）。
2. `broker_cluster_dist_SUITE` 的 peer 代码路径过滤写死了 `_build/test`。CT 的构建目录按 profile 命名，`rebar3 as quic ct` 下该串不匹配，于是 peer 只拿到 suite 目录、连 `ra.app` 都找不到，四个分布式用例全部在 `init_per_testcase` 失败。改为「以 `ebin` 结尾」后与 profile 无关。

**已声明的限制 / 边界**：

- **默认不监听**：QUIC 无证书即拒绝启动，而拒绝启动是该 app 的启动失败，release 会起不来。启用顺序见 `docs/operations.md` §1.2。
- **流信用是配额不是补充**：同一 QUIC 连接上重连超过 `max_streams_per_conn` 次后，客户端必须新建 QUIC 连接。这是 quicer 0.4.12 的实测限制，不是设计偏好。
- **只有 `rebar3 as quic` 构建带 NIF**：默认 release 里没有 `quicer`，也就没有 QUIC 端口（`broker_proto_mqtt_quic` 这个 app 本身在两个 release 里都有，只是 `listeners => []`）。运维上要先确认 `rebar3 as quic release` 的产物。
- **DTLS 不相关**：QUIC 自带 TLS 1.3，与 MQTT-SN 的明文 UDP 是两回事；`broker_security.tls.enabled` 对 QUIC 是「证书来源」而不是「开关」。

---

## 4.14 S9-A 追加（2026-11-11）：A2A 1.0.0 JSON-RPC 前端（`broker_proto_a2a`）

**是什么**：A2A `1.0.0` 的 JSON-RPC 传输绑定（spec §9）在统一消息内核之上的一层 adapters。S9-A 只交付**协议底座**：JSON-RPC 2.0 信封、`A2A-Version` 协商、`broker_security` 认证/ACL 接线、HTTP/1.1 与 SSE 的出站原语，以及**一个真实方法** `SendMessage` 的 echo 实现。**没有 Task 状态机、没有 Agent Card、没有流式业务**——那些是 S9-B/S9-C。

**两个 app**（ADR-026 §D1 的依赖方向 `adapter → base → kernel`）：

| app | 形态 | 内容 |
|---|---|---|
| `broker_proto_agent_rpc` | 纯库：无 supervisor、无 listener、无自有 env | `agent_rpc_json`（信封）、`agent_rpc_error`（错误码表）、`agent_rpc_version`（版本协商）、`agent_rpc_http`（HTTP/1.1 帧）、`agent_rpc_sse`（SSE 帧）、`agent_rpc_auth`（凭据 → `broker_security`） |
| `broker_proto_a2a` | app + 监督树，**默认零 listener** | `broker_proto_a2a_app`（boot 校验）、`..._sup`（listener 为最后一项）、`a2a_listener`（ranch_protocol）、`a2a_conn`（每连接 keep-alive 循环）、`a2a_rpc`（方法分派 + 全部门控） |

**能力矩阵（S9-A 完成态）**：

| 能力 | 状态 | 说明 |
|---|---|---|
| JSON-RPC 2.0 信封 | 已支持 | `jsonrpc` 必须 `"2.0"`、`method` 非空字符串、`id` 为 string/number/null、`params` 缺省为 `{}` |
| batch（顶层数组） | **不支持** | 回 `-32600`。A2A 绑定只定义单请求，而「部分成功」在会创建 Task 的方法上没有可解释语义 |
| notification（无 `id`） | **不支持** | 回 `-32600`。A2A 全部方法是请求-响应 |
| `SendMessage` | 已支持（**echo**） | 返回 `SendMessageResponse.message` 分支：`role = "ROLE_AGENT"`、**新的** `messageId`（base64url 128 bit）、沿用或生成 `contextId`、原样带回 `parts`/`metadata`。**不创建 Task、不写日志** |
| 其余 10 个方法（`GetTask`/`ListTasks`/`CancelTask`/`SendStreamingMessage`/`SubscribeToTask`/Push config 三件套/`GetExtendedAgentCard`） | **未实现** | 一律 `-32601`（HTTP 200）。S9-B/S9-C 逐个落地 |
| `A2A-Version` 协商 | 已支持（仅头形式） | 只接受 `Major.Minor`；缺失/空按 `0.3` **读入**，但服务端只声明 `["1.0"]`，因此缺失头 → `-32009`（HTTP 400）。query 参数形式不实现 |
| 认证 | 已支持 | `Authorization: Bearer <token>` 或 `X-API-Key`，解析为 `{token, T}` 交给 `broker_security:authenticate_conn/1`。两头同时存在且不同 → 拒绝。**不做 JWT/JWKS**（ADR-026 §D8） |
| `require_auth` | 默认 `true` | adapter 自有 env，`false` 只在**回环绑定**下允许（boot 校验拒绝宽绑定）；不动 `broker_security` 的 `{require_auth, []}` |
| ACL | 已支持 | `publish` + destination `$a2a/task/echo`（S9-A 固定值，S9-B 换成真实 task id）；拒绝回裸 `403`，不包 JSON-RPC 信封 |
| 请求体上限 | 已支持 | `min(max_body_bytes, broker_limits:max_message_bytes())`，默认 1 MiB；`Content-Length` 超限**不读体**直接 `413` + `Connection: close` |
| chunked 请求体 | 已支持 | 同上限，逐块累加校验 |
| `Expect: 100-continue` | 已支持 | 先回 `HTTP/1.1 100 Continue\r\n\r\n` 再读体 |
| keep-alive | 已支持 | 每连接一个进程循环处理，`Connection: close` 或超时退出；单连接上限 1000 请求 |
| `/health` | 已支持 | `GET /health` → `200 {"status":"ok"}`，不需认证，仅供探活 |
| SSE 出站原语 | 库就绪，**未接方法** | `agent_rpc_sse` 产帧、`agent_rpc_http:chunk/1` 包 chunked；S9-C 才接到流式方法 |
| HTTP/2、gRPC/REST 绑定 | **不支持** | 非目标（ADR-026 §D8） |
| TLS | 随 `broker_security.tls` | enabled 时用 `ranch_ssl`，否则 `ranch_tcp` |
| 默认监听 | **不监听** | `listeners => []`（ADR-026 §D4）。8180/8081/8082 都不由本阶段占用 |

**错误映射**（A2A §5.4 + JSON-RPC 2.0）：

| 情形 | HTTP | JSON-RPC code |
|---|---|---|
| 非 JSON 体 | 400 | `-32700`（`id = null`） |
| 信封不合法 / batch / 无 `id` | 400 | `-32600`（`id = null`） |
| 未知方法 | **200** | `-32601` |
| 方法参数不合法 | **200** | `-32602` |
| `A2A-Version` 不支持（含缺失） | 400 | `-32009`，`data.supported = ["1.0"]`，`id = null` |
| 无/错凭据 | 401 | 裸 HTTP，`WWW-Authenticate: Bearer realm="a2a"` |
| ACL 拒绝 | 403 | 裸 HTTP，空体 |
| 请求体超限 | 413 | 裸 HTTP，`Connection: close` |
| 非 JSON media type | 415 | 裸 HTTP |

**验证顺序即安全边界**：media type → 凭据 → 版本 → JSON-RPC 信封 → 方法分派。无凭据的请求在解析 body 之前就被拒，版本不支持的请求不会走到方法分派。

**证据**：

| 类型 | 位置 | 规模 |
|---|---|---|
| CT 套件（底座） | `apps/broker_proto_agent_rpc/test/` | 6 套件 **69 例**：`json` 16、`error` 8、`version` 12、`http` 13（真实 socket）、`sse` 7、`auth` 13（真实 `broker_security`） |
| CT 套件（listener） | `apps/broker_proto_a2a/test/a2a_listener_SUITE.erl` | **16 例**：echo、版本缺失/不支持、401×2、403、`-32601`、`-32700`、`-32602`、413、415、keep-alive、close、health、匿名回环放行、匿名宽绑定拒绝启动。全部 `port => 0` |
| 全量回归 | `rebar3 ct` | **908 例全通过**（基线 823 + 新增 85，59 套件） |
| 真实客户端 | `curl`（下节原文） | **11 条**请求/响应原文 |

**`curl` 实测（2026-11-11，证据节点 127.0.0.1:18091，`require_auth => true`，用户 `agent-s9a` 持 token）**：

```
$ curl -sS -i -X POST http://127.0.0.1:18091/ \
    -H 'Content-Type: application/json' -H 'A2A-Version: 1.0' \
    -H 'Authorization: Bearer s9a-evidence-token' \
    -d '{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{
         "messageId":"m1","role":"ROLE_USER","contextId":"ctx-1",
         "parts":[{"text":"hello agent"}]}}}'
HTTP/1.1 200 OK
connection: keep-alive
content-length: 157
content-type: application/json

{"id":1,"jsonrpc":"2.0","result":{"message":{"contextId":"ctx-1",
 "messageId":"jUvJeI6F5f8-rOBRz4Zc8Q","parts":[{"text":"hello agent"}],
 "role":"ROLE_AGENT"}}}
```

| # | 请求 | 响应 |
|---|---|---|
| 1 | `SendMessage` + Bearer + `A2A-Version: 1.0` | `200`，`result.message.role = "ROLE_AGENT"`，`messageId` 与请求不同（上） |
| 2 | 同上，去掉 `Authorization` | `401`，`www-authenticate: Bearer realm="a2a"`，空体 |
| 3 | `A2A-Version: 2.0` | `400`，`{"error":{"code":-32009,...,"data":{"supported":["1.0"]}},"id":null}` |
| 4 | 不带 `A2A-Version` | `400`，同上 `-32009`（按 0.3 读入，但 0.3 不在支持列表） |
| 5 | `method: "GetTask"` | `200`，`{"error":{"code":-32601,"message":"Method not found"},"id":2}` |
| 6 | `Content-Type: text/plain` | `415`，空体 |
| 7 | `Content-Length: 2000000` | `413`，`connection: close`，空体 |
| 8 | body 为 `not json` | `400`，`{"error":{"code":-32700,"message":"Parse error"},"id":null}` |
| 9 | `GET /health`（无凭据） | `200`，`{"status":"ok"}` |
| 10 | 同一连接连发两次（`curl` 复用） | 两次 `200`，`Connection #0 left intact` / `Re-using existing connection` |
| 11 | ACL 配 `deny $a2a/#`（另一端口 18092） | `403`，空体 |

**已声明的限制 / 边界**：

- **echo 不是 A2A 实现**：`SendMessage` 只回一条消息，不产生 `Task`。任何依赖 `result.task` 的客户端在 S9-A 上拿不到 task，会走 `result.message` 分支。`GetTask` 等一律 `-32601`。
- **无状态**：进程不保留任何会话状态，重启即遗忘；`contextId` 只是回显，S9-B 才有 context 语义。
- **默认不监听**：`listeners => []`，运维显式配置 `#{port => 8081, ref => {a2a, 8081}}` 才开端口；18091 只是本次证据端口。
- **不做 JWT**：只接受 `broker_user` 表里的不透明 token，不验签、不取 JWKS、不实现 OAuth AS。
- **只 HTTP/1.1**：无 HTTP/2、无 gRPC、无 REST 绑定。
- **SSE 未接业务**：库有帧与 chunk 原语，但没有任何方法返回 `text/event-stream`；S9-C 才有流。

---

## 4.15 S9-B 追加（2026-11-12）：A2A Task 生命周期与 Agent Card 发现

**是什么**：S9-B 把 S9-A 的 `SendMessage` echo 换成真正的 **Task 生命周期**，并按 ADR-026 §D3 落地 **Agent Card 发现面**。能力分三块：

1. **Task 状态机 + 事件溯源日志**：Task 的每次状态变化都是一条普通 `#broker_message{}`，destination = `$a2a/task/<TaskId>`，分区由 `broker_router_hash:route/3` 求得（ADR-010 是唯一分区真相），写入走 `broker_queue:append/3`（唯一写路径，ADR-007 的可靠性档与限额原样生效）。**没有第二套日志、没有第二套消息模型、不用 cursor**。
2. **投影是事件的折叠**：`a2a_task_projection` 是纯函数，把 `$a2a/task/<id>` 的事件按序折叠成 Task；投影放在该 Task 所属 shard 的 ETS 里（每 shard 一个 gen_server 串行化），Mnesia 完全不参与。boot 时 `a2a_task_recovery` 全量重放每个分区，把投影重建出来——**"投影等于日志"是可验证的，不是口号**。
3. **Agent Card 与控制面**：`broker_meta` 新增第 12 张表 `agent_card`（ADR-026 §D3 显式修订 ADR-002 的冻结表清单），`/.well-known/agent-card.json`（ETag/`If-None-Match` 304/`Cache-Control`）+ 项目私有 catalog `GET /agents` + JSON-RPC `GetExtendedAgentCard`。

> **对 §4.14 阶段快照的说明**：§4.14 里「`GetTask` 等一律 `-32601`」「echo 不建 Task」「destination 固定 `$a2a/task/echo`」等说法是 **S9-A 完成态**的记录，保留原文不动。S9-B 之后这些都被取代，当前事实以下面各表为准。

### 4.15.1 方法能力矩阵（S9-B 完成态）

| 方法 | 状态 | 语义要点 |
|---|---|---|
| `SendMessage` | **已支持（建 Task）** | 返回 `result.task`（不再走 `result.message` 分支）。`task_auto_complete = true`（默认）时同步推进 `SUBMITTED → WORKING → agent message → COMPLETED` 后才回包，即 ADR-025 §D4 的 `return_immediately = false` 语义 |
| `GetTask` | 已支持 | `params.id` 必填。本租户存在 → 200 + Task；不存在 / 跨租户 → **404 + `-32001`**（跨租户与不存在同码，id 不是存在性预言机） |
| `ListTasks` | 已支持 | `contextId` / `status`（单个或数组，按 proto 枚举名解析）过滤；`pageSize` 默认 50、上限 100；`pageToken` = 下一页起点 TaskId（不透明）。不合法状态 → `-32602` |
| `CancelTask` | 已支持 | 非终态 → 200 + `TASK_STATE_CANCELED`；终态 → **400 + `-32002`**（终态不可变） |
| `GetExtendedAgentCard` | 已支持 | 该 card 有 `extended_card` → 200；无 → **400 + `-32007`**（`extended_agent_card_not_configured`） |
| `SendStreamingMessage` / `SubscribeToTask` / Push config 三件套 | **仍未实现** | 一律 `-32601`（HTTP 200）。S9-C |

**Task 状态机**（`a2a_task.erl`，proto 9 值）：`TASK_STATE_UNSPECIFIED` / `SUBMITTED` / `WORKING` / `INPUT_REQUIRED` / `AUTH_REQUIRED` / `COMPLETED` / `FAILED` / `CANCELED` / `REJECTED`。终态四个（`COMPLETED`/`FAILED`/`CANCELED`/`REJECTED`）**无出边**；中断态两个（`INPUT_REQUIRED`/`AUTH_REQUIRED`）可回到 `WORKING`；`WORKING → WORKING` 允许（进度上报）。迁移表就是 ADR-025 §D3 那一张，`a2a_task_SUITE` 穷举 81 对状态逐对断言。

### 4.15.2 事件日志的形状

一条 Task 事件 = 一条普通消息：

| 字段 | 值 |
|---|---|
| `destination` | `<<"$a2a/task/", TaskId/binary>>` |
| `payload` | A2A `StreamResponse` 分支的线上 JSON（`task` / `statusUpdate` / `artifactUpdate` / `message`），外加项目私有 `_meta.unified-mq = {seq, kind}` |
| `payload_encoding` | `json` |
| `persistence` | `durable` |
| `reliability` | `broker_proto_a2a.task_reliability`（默认 `fsync`）；创建事件与终态事件**同档**（ADR-025 §D4） |
| `partition_id` | `broker_router_hash:route/3` 求出的分区，同 Task 全部事件落同一分区，重放保序 |

`_meta.unified-mq` 是**加法字段**：标准 A2A 客户端忽略它；恢复路径用它区分「创建快照」与「增量」，不用猜 JSON 形状。

**恢复语义**（ADR-025 §D5/§D6）：

- boot 全量重放（从各分区 offset 0 折叠 `$a2a/task/` 前缀事件），**不做增量 checkpoint**（S9-F 定稿：不实现，两个从未被读的 env 已作为死配置删除；见 §4.19 与 `docs/security.md` §12.1）。
- 首条可见事件不是创建快照（创建事件已被 retention GC）→ 补一条服务端生成的 `FAILED` + `metadata.reason = history_lost` 终态事件，**不返回半截 Task**；补写事件自身可被下一次重放识别，因此重复 boot 幂等。
- 分片串行化：`phash2(TaskId, N)` 定 shard，`create`/`cancel`/`apply_event` 都经该 shard 的 gen_server，"读状态→校验迁移→追加事件→更新投影" 对所有同 Task 请求原子。不同 Task 不同 shard 互不等待。
- 一个 shard 崩了 → registry 是 `one_for_all`，整组重启并由 recovery 重放（ETS 缓存本就是缓存）。
- 上述四条由 `a2a_task_recovery_SUITE`（4 例）端到端驱动 `recover/0` 覆盖：健康 Task 从 offset 0 重建、非法迁移保留最后合法状态且不改写日志、`history_lost` 恰好一条 `FAILED` 修复、重复 boot 不再追加修复。每个属性各有一次源码级变异验证（见 changelog）。

### 4.15.3 Agent Card 发现面

| 端点 | 行为 |
|---|---|
| `GET /.well-known/agent-card.json` | RFC 8615 公开卡。`?agent=<id>` 选择；无参取**字母序首个 active** card（确定性，不依赖 Mnesia 行序）。有效凭据且有 extended 变体 → 返回 extended；匿名 → 只回公开卡。`ETag: "<version>-<content hash>"`，`If-None-Match` 命中 → `304` 空体；`Cache-Control: max-age=<agent_card_max_age>`（默认 60）。未知 agent → `404 {"error":"agent_card_not_found"}` |
| `GET /agents` | **项目私有** catalog（A2A spec 未定义注册 API，R-D4）。支持 `skill`（id/name/tags 任一匹配）、`tag`、`provider`、`capability`（`capabilities.<name> === true` 或 `extensions[].uri`）过滤；`pageSize` 默认 50 / 上限 100；`pageToken` = 上一页最后一张卡的 agent id。响应 `{"agents":[...], "nextPageToken"?}` |
| JSON-RPC `GetExtendedAgentCard` | `params.agent` 选择 card；无 extended 变体 → `-32007` |

**身份解析（安全边界）**：`/.well-known/agent-card.json` 与 `/agents` 都**不需要凭据**，但**不是跨租户的**——无凭据时身份是 `agent_rpc_auth:anonymous()`，其 tenant 为 `broker_security:default_tenant()`（默认 `t0`）。所以「匿名可读」= **在默认租户内可读**，看不到 `t1`/`t2` 的卡。带凭据但凭据无效 → `401`（不是降级成匿名）。CT 与 `curl` 证据都按这条断言。

**boot 种子**：`broker_proto_a2a.agent_cards` 是配置里的初始卡列表，`a2a_card:seed/0` 在 app 启动时幂等写入 `broker_meta`——内容与状态未变则**不 bump version**（否则每次重启都让所有客户端缓存失效）；格式不合法（缺 `name`/`description`/`supportedInterfaces`/`version`/`capabilities`/`defaultInputModes`/`defaultOutputModes`/`skills`）→ **启动失败**，不静默跳过。管理面 CRUD **未排期**（S9-F 复核后不做，见 `docs/architecture.md` 的延期表）。

### 4.15.4 错误映射（新增部分）

| 情形 | HTTP | JSON-RPC code |
|---|---|---|
| Task 不存在 / 跨租户 | **404** | `-32001` `task_not_found` |
| 终态再取消 | **400** | `-32002` `task_not_cancelable` |
| card 无 extended 变体 | **400** | `-32007` `extended_agent_card_not_configured` |
| `GetTask`/`CancelTask` 的 `id` 缺失或非字符串 | 200 | `-32602` |
| `ListTasks` 的 `status` 不是合法枚举 | 200 | `-32602` |
| 其余（信封/版本/凭据/media type） | 同 §4.14 | 同 §4.14 |

注意 `task_not_found` 与 `task_not_cancelable` **不再**是 200：A2A §5.4 把它们放在 404/400，只有信封类错误（`-32600`/`-32601`/`-32602`）保持 200。

### 4.15.5 证据

| 类型 | 位置 | 规模 |
|---|---|---|
| CT（控制面） | `apps/broker_meta/test/broker_meta_SUITE.erl` | **12 例**（基线 10 + 2：`agent_card_crud_bumps_version`、`agent_card_registration_is_serialized`（version 1..10 无缺口）；`schema_has_the_frozen_tables` 断言改为 12 表） |
| CT（状态机） | `apps/broker_proto_a2a/test/a2a_task_SUITE.erl` | **11 例**（9 状态、81 对迁移穷举、终态无出边、wire 短名往返） |
| CT（日志） | `apps/broker_proto_a2a/test/a2a_event_SUITE.erl` | **6 例**（destination 往返、payload 是 JSON binary、`_meta` 内容、可靠性档校验） |
| CT（投影） | `apps/broker_proto_a2a/test/a2a_task_projection_SUITE.erl` | **8 例**（折叠、非法迁移、`history_lost` 检测、repair 幂等） |
| CT（启动重放） | `apps/broker_proto_a2a/test/a2a_task_recovery_SUITE.erl` | **4 例**（真实 `recover/0`：offset 0 重建、非法迁移只记日志、`history_lost` 一条终态修复、重复 boot 幂等；四例各有源码级变异证据） |
| CT（端到端） | `apps/broker_proto_a2a/test/a2a_listener_SUITE.erl` | **33 例**（S9-A 16 例改写 + 新增 17：Task 生命周期 11 + Agent Card 6；全部 `port => 0`） |
| 全量回归 | `rebar3 ct` | **952/952、62 套件**（基线 908/59，零 FAILED） |
| 真实客户端 | `curl`（下节原文） | **25 条**请求/响应原文 |

### 4.15.6 `curl` 实测（2026-11-12，证据节点 127.0.0.1:18093）

节点配置：`task_shards => 4`、`task_reliability => fsync`、`require_auth => true`，用户 `agent-s9b`（tenant `t1`）与 `agent-s9b-two`（tenant `t2`），三张种子卡（t1 的 `echo` 带 extended、t1 的 `summarizer` 无 extended、t2 的 `echo`）。

```
$ curl -sS -X POST http://127.0.0.1:18093/ \
    -H 'Content-Type: application/json' -H 'A2A-Version: 1.0' \
    -H 'Authorization: Bearer s9b-evidence-token' \
    -d '{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{
         "messageId":"m1","role":"ROLE_USER","contextId":"ctx-s9b",
         "parts":[{"text":"hello agent"}]}}}'
{"id":1,"jsonrpc":"2.0","result":{"task":{
  "contextId":"ctx-s9b",
  "history":[{"contextId":"ctx-s9b","messageId":"m1","parts":[{"text":"hello agent"}],
              "role":"ROLE_USER","taskId":"7SkevM2cFaECEmgbiPa59Q"},
             {"contextId":"ctx-s9b","messageId":"HeJM02ADIKX4B1xOJXNiEw",
              "parts":[{"text":"hello agent"}],"role":"ROLE_AGENT",
              "taskId":"7SkevM2cFaECEmgbiPa59Q"}],
  "id":"7SkevM2cFaECEmgbiPa59Q",
  "status":{"state":"TASK_STATE_COMPLETED","timestamp":"2026-11-11T17:49:34.640Z"}}}}
```

| # | 请求 | 响应 |
|---|---|---|
| 1 | `SendMessage`（`task_auto_complete=true`） | `200`，`result.task.status.state = TASK_STATE_COMPLETED`，`history` 含用户消息 + agent 消息（上） |
| 2 | `GetTask` 同一 id | `200`，与 1 的 task 完全一致（投影不是缓存副本，是同一折叠结果） |
| 3 | `GetTask` 不存在的 id | **`404`** `{"error":{"code":-32001,"message":"Task not found"},"id":3}` |
| 4 | `ListTasks` `{"contextId":"ctx-s9b"}` | `200`，`result.tasks` 含该 context 全部 Task |
| 5 | `ListTasks` `pageSize=1` → 用 `nextPageToken` 取第二页 | 两页各一条，**不重不漏**；单条时不返回 `nextPageToken`（下节分页示例） |
| 6 | `CancelTask` 已 COMPLETED 的 Task | **`400`** `{"error":{"code":-32002,"message":"Task cannot be canceled"},"id":7}` |
| 7 | 用 t2 凭据 `GetTask` t1 的 Task | **`404`** + `-32001`，与 #3 逐字相同（不泄露存在性） |
| 8 | `GET /.well-known/agent-card.json`（匿名） | **`404`** `{"error":"agent_card_not_found"}`——匿名 = 默认租户 `t0`，那里面没有种子卡 |
| 9 | `GET /.well-known/agent-card.json?agent=echo` + t1 凭据 | `200`，返回 extended 卡（`name = "Echo Agent (extended)"`、`description = "internal view"`），带 `etag`/`cache-control: max-age=60` |
| 10 | 同上 + `If-None-Match: <上一步 ETag>` | **`304`**，空体，`etag` 原样返回 |
| 11 | `GET /agents`（t1） | `200`，两张卡（`Echo Agent`、`Summarizer`），`cache-control: max-age=60` |
| 12 | `GET /agents?tag=nlp` | `200`，只剩 `Summarizer` |
| 13 | `GET /agents?capability=streaming` | `200`，只剩 `Summarizer`（唯一 `capabilities.streaming = true`） |
| 14 | `GET /agents?pageSize=1` → `nextPageToken=echo` | 第一页 `Echo Agent` + `nextPageToken`；带 token 的第二页是 `Summarizer` |
| 15 | `GET /agents` + t2 凭据 | `200`，只有 `Tenant Two Echo`（catalog 按租户隔离） |
| 16 | JSON-RPC `GetExtendedAgentCard` `{"agent":"echo"}` | `200`，`result` 是 extended 卡 |
| 17 | `GetExtendedAgentCard` `{"agent":"summarizer"}` | **`400`** `{"error":{"code":-32007,"message":"Extended agent card is not configured"},"id":10}` |
| 18 | 停节点 → 用同一数据目录重启 → `GetTask` 同一 id | `200`，Task 与重启前**逐字段相同**（boot replay 从 WAL 重建投影） |
| 19 | 重启后 `ListTasks` | `200`，任务数 1（只有 WAL 里的真任务，没有重复投影） |
| 20 | `task_auto_complete=false` 下 `SendMessage` | `200`，`status.state = TASK_STATE_SUBMITTED`（留给异步执行器） |
| 21 | `CancelTask` 该非终态 Task | `200`，`status.state = TASK_STATE_CANCELED` |
| 22 | 再 `CancelTask` 同一 Task | **`400`** + `-32002`（终态不可变） |
| 23 | `GetTask` 无凭据 | **`401`**，`www-authenticate: Bearer realm="a2a"`，空体（在解析 body 之前拒） |
| 24 | `GET /health` 无凭据 | `200` `{"status":"ok"}` |
| 25 | `ListTasks` `{"status":"TASK_STATE_BOGUS"}` | `200` `{"error":{"code":-32602,...}}`（未知状态是参数错误，不静默放宽成"全部"） |

分页实测（`pageSize=1` 两页，`ctx-page` 下两个 Task）：

```
$ curl -sS -X POST .../ -d '{"jsonrpc":"2.0","id":3,"method":"ListTasks",
      "params":{"contextId":"ctx-page","pageSize":1}}'
{"id":3,"jsonrpc":"2.0","result":{
  "nextPageToken":"FPQMK-dMUU-bOUpp-IDDrg",
  "tasks":[{"id":"FPQMK-dMUU-bOUpp-IDDrg", ...}]}}

$ curl -sS -X POST .../ -d '{"jsonrpc":"2.0","id":4,"method":"ListTasks",
      "params":{"contextId":"ctx-page","pageSize":1,
                "pageToken":"FPQMK-dMUU-bOUpp-IDDrg"}}'
{"id":4,"jsonrpc":"2.0","result":{
  "tasks":[{"id":"woXcwqJB52z5nsM_8lleXA", ...}]}}
```

### 4.15.7 已声明的限制 / 边界

- **单节点**：投影在本地 shard 的 ETS；跨节点访问同一 Task（非 owner 节点 `GetTask`）没有重定向/代理，是 S9-C+ 的演进位。
- **全量重放是可扩展性上界**：每次 boot 扫全部分区，启动时间随日志量增长（分钟级，见 `docs/operations.md`）；**不做持久化 checkpoint**（S9-F 定稿），S9-B 声明但从未被读的两个 env 已删除。
- **无真实 agent 执行器**：`task_auto_complete=true` 时内建 echo agent 同步跑完；`false` 时 Task 停在 `SUBMITTED`，需要外部执行器调 `a2a_task_registry:apply_event/4`。两者都不是"agent 推理"。
- **失败路径计数器未加**：`a2a_state_violation`/`a2a_task_history_lost`/`a2a_checkpoint_corrupt` 三个键**不加**（S9-F 定稿：不动 `broker_metrics` 冻结键集，见 `docs/security.md` §12.1 第 17 条）。S9-B 用 `logger` 记事件，`snapshot/0` 的键集合不变。
- **`/agents` 是项目私有接口**：A2A spec 没有注册 API；客户端不能假设别家 A2A 服务有这个端点。
- **Agent Card 无签名**：`securitySchemes` 只能声明外部 scheme/URL，不做 JWS/PKI（收敛报告 §13 非目标）。card 里不放静态密钥（R-D6）。
- **默认仍不监听**：`listeners => []`。18093 只是本次证据端口。

---

## 4.16 S9-C 追加（2026-11-12）：SSE 流式任务事件 + 出站 Push Webhook

**是什么**：S9-C 给 S9-B 的 Task 接上两个**都不阻塞**的交互面——SSE 流式只占用客户端一条连接、出站 Push 完全异步：

1. **SSE 流式**（`a2a_stream`）：`SendStreamingMessage` / `SubscribeToTask` 的响应体是 `text/event-stream`；每个 `data:` 帧是一个**完整 JSON-RPC 2.0 Response**（`task` / `statusUpdate` / `artifactUpdate` / `message` 分支，照 R-T2），帧内带项目私有 `_meta.unified-mq = {seq, kind}`。流在**终态/中断态**事件转发后关闭，到达 `sse_max_duration_ms` 同样关闭（响亮失败，不无限挂连接）；空闲期发 SSE 注释行 `: ping`（`sse_heartbeat_ms`）保活。
2. **出站 Push**（`a2a_push` / `a2a_push_auth` / `a2a_push_worker`）：Task 到终态/中断态时，分片把该 Task 的 push config 以 `cast` 交给 worker（**任务终态不等投递**）；worker 侧 `guard`（全局 `egress_allowlist` ∩ 租户 `push_tenant_allowlist`）→ 手写 HTTP/1.1 `POST` 到**已解析并校验过的 IP**（带 `Host` 头）→ 只读状态行、禁 3xx、响应体上限 `push_max_response_bytes`（64 KiB）。失败按 `push_max_attempts` 次指数退避（`push_base_backoff_ms × 2^attempt`，封顶 `push_max_backoff_ms`），超过 `push_ttl_ms` 放弃，耗尽/过期把失败写成 `$a2a/push/dlq/<tenant>` 上的**一条普通消息**。
3. **控制面**：`broker_meta` 新增**第 13 张表 `push_config`**（ADR-026 §D6 amends ADR-002），行内**不存密钥**——密钥只在 `broker_proto_a2a.push_auth_secrets` env，按 scheme 名取用（ADR-026 §D6 第 6 条「不接受客户端明文密钥」）。

> **对 §4.15.1 阶段快照的说明**：§4.15.1 里「`SendStreamingMessage` / `SubscribeToTask` / Push config 三件套 **仍未实现**，一律 `-32601`」是 **S9-B 完成态**的记录，保留原文不动。S9-C 之后这 6 个方法都已接线，当前事实以下面各表为准。

### 4.16.1 方法能力矩阵（S9-C 对 §4.15.1 的增量）

| 方法 | 状态 | 语义要点 |
|---|---|---|
| `SendStreamingMessage` | **已支持（SSE）** | 建 Task 后返回 `{stream, Plan}`，`a2a_conn` 识别后接管 socket 写 `text/event-stream`。`task_auto_complete=true` 时同步推进到终态，事件**逐条**以 `data:` 帧流出，随后关流 |
| `SubscribeToTask` | **已支持（SSE）** | `params.id` 必填，校验 Task 属于本租户。**从 offset 0 重放历史事件**再跟随；未知/跨租户 Task → **404 + `-32001`**（与 `GetTask` 同码） |
| `CreateTaskPushNotificationConfig` | **已支持** | `push_enabled=false` → **400 + `-32003`**（`push_notification_not_supported`）；启用时 upsert 配置，`config.id` **由服务端生成**（`base64url(sha256(Tenant‖0‖Task‖0‖Url))[:9]`，防枚举） |
| `GetTaskPushNotificationConfig` | **已支持** | 按 `{taskId, configId}` 读；跨租户/不存在 → **404 + `-32001`** |
| `ListTaskPushNotificationConfigs` | **已支持** | 按 `taskId` 列出，只含本租户行 |
| `DeleteTaskPushNotificationConfig` | **已支持** | 幂等删除，成功 `result = {}` |

**SSRF 校验在投递路径上，不在配置写入路径上。** `CreateTaskPushNotificationConfig` 只校验「`url` 是 `http`/`https` 且 host 非空」，**不**在写入时拒绝非白名单 host（`curl` 证据 §4.16.6 #11 实测 `http://10.0.0.5/hook` 写入成功）。真正的白名单交集、私网判定、pin IP 都在 worker 的 `prepare` 里做，失败时该条投递被跳过并记日志（`a2a push skipped ... {guard_refused, host_not_allowlisted}`），**不影响任务终态**。这是有意的：配置是声明，投递才是出站动作。

### 4.16.2 SSE 帧与关流语义

| 关注点 | 行为 |
|---|---|
| 响应头 | `content-type: text/event-stream`、`transfer-encoding: chunked`、`cache-control: no-cache`、`connection: keep-alive` |
| 数据帧 | 每事件一帧 `data: <json-rpc-response>\n\n`；`json` 是完整 JSON-RPC 2.0 Response（含 `id`），`result` 里是 `task`/`statusUpdate`/`artifactUpdate`/`message` 分支 |
| 心跳 | 空闲超过 `sse_heartbeat_ms`（默认 15000，证据节点 3000）发一行 `: ping`（SSE 注释，客户端忽略） |
| 关流条件 | ①转发完终态/中断态事件；②到达 `sse_max_duration_ms`（模块默认 600000，出厂 `sys.config` 配 1800000）；③历史 offset 越界（被 retention GC）→ 先发一个 `status=failed` 事件再关 |
| 订阅语义 | **不建 SubRef、不 pin retention**（ADR-025 §D7）。跟随走分区邮箱钩子，落后靠「重订阅从 offset 0 重放」达成等价可用性，不让永不结束的订阅抬高分区水位 |
| 重放 | `SubscribeToTask` 先 `drain` `From` 起的历史事件（`seq` 单调），再 `await` 新事件 |

### 4.16.3 Push 配置行与投递链路

`push_config` 行（10 元组，主键 `{TenantId, TaskId, ConfigId}`）：

| 列 | 值 |
|---|---|
| `{TenantId, TaskId, ConfigId}` | 主键；`ConfigId` 服务端生成 |
| `Url` | binary，`http`/`https` |
| `AuthScheme` | `undefined`（不带认证）或 scheme 名（须在 `push_auth_secrets` 里有对应密钥） |
| `AllowPrivate` | 该配置是否允许连接私网/loopback（`push_tenant_allowlist` 的条目决定） |
| `UpdatedAt` / `Version` | upsert 时刷新、`Version` 单调 +1 |

投递链：

```
a2a_task_shard:maybe_push/2（终态/中断态挂点，cast，不等）
  └─► a2a_push_worker:prepare/4
        ├─► a2a_push:guard/3        allowlist 交集 → validate_url → resolve → is_private_address
        ├─► a2a_push_auth:headers/3 X-A2A-Timestamp / X-A2A-Nonce / X-A2A-Task-Id / X-A2A-Config-Id
        │                           + 声明 scheme 时：Authorization: Bearer … 或 X-A2A-Signature: sha256=<hex>
        └─► a2a_push:deliver/3      连已校验 IP；只读状态行；3xx 即失败；体 ≤ 64 KiB
              └─► 失败 → 退避重试 → 耗尽/过期 → write_dlq → $a2a/push/dlq/<tenant>（普通 #broker_message{}）
```

- **签名口径**：`X-A2A-Signature: sha256=<hex>` 是 HMAC-SHA256(secret, `timestamp ‖ "." ‖ nonce ‖ "." ‖ body`)，`secret` 取 `push_auth_secrets[scheme].secret`。
- **scheme 是配置键名，不是自由字符串**：客户端声明了一个 `push_auth_secrets` 里没有的 scheme → 该条投递被跳过（`{auth_not_configured, not_configured}`），**不是**回落到无签名投递（`curl` 证据 §4.16.6 前的诊断即此行为）。
- **DLQ 消息形状**：`destination = <<"$a2a/push/dlq/", Tenant/binary>>`、`message_id = TaskId`（任务即失败主体）、`payload_encoding = json`、`reliability = fsync`，payload 是 `{taskId, configId, url, attempts, reason, _meta.unified-mq.kind = pushDlq}`。它是**可订阅、可审计的普通消息**，与 `$dlq/...` 同一手法；写失败只 `logger`，不抛。
- **退避属于「一条投递」，不属于 worker 队列**（2026-11-28）：每条 pending 行带自己的 `due`，队列按 `due` 升序排列，单一定时器永远为上膛最早到期的那一条；`epoch` 让被取代的定时器消息变成 no-op（而不是提前送一条尚未到期的行）。两条此前没有测试的后果都被堵上：(1) 一条在退避等待的旧投递不再把**新任务的首次投递**堵在身后；(2) 任何一次唤醒都不会让队头那条**早于自身退避**重试。参数（`push_max_attempts` / `push_base_backoff_ms` / `push_max_backoff_ms` / `push_ttl_ms`）一字未动，只是不再由队列位置决定何时发。证据：`a2a_stream_push_SUITE` 的 `push` 组新增 `a_fresh_delivery_is_not_queued_behind_a_backing_off_one`（旧投递退避 5s 时，新任务的投递仍在 3s 内到达；改回「单 FIFO + 取队头」即红）与 `a_retry_waits_for_its_own_backoff`（1s 退避内不得二次投递；把 `due` 算成当前时间即红）。

### 4.16.4 错误映射（新增部分）

| 情形 | HTTP | JSON-RPC code |
|---|---|---|
| `push_enabled=false` 时的 Push 四方法 | **400** | `-32003` `push_notification_not_supported` |
| `SubscribeToTask` / Push 读删的 Task/config 不存在或跨租户 | **404** | `-32001` `task_not_found` |
| 其余（信封/版本/凭据/media type/`-32602`） | 同 §4.14 / §4.15 | 同 §4.14 / §4.15 |

### 4.16.5 证据

| 类型 | 位置 | 规模 |
|---|---|---|
| CT（流式 + Push + guard） | `apps/broker_proto_a2a/test/a2a_stream_push_SUITE.erl` | **20 例**（新套件）：`stream` 7（流式建 Task + 终态关流 / 帧是 JSON-RPC Response / `SubscribeToTask` offset 0 重放 / 未知任务 404 / 心跳保活 / 中断态关流 / 慢读者不 pin retention）、`push` 5（禁用回 `-32003` / CRUD 往返 / 配置租户隔离 / 终态事件投递 / 重试后写 DLQ）、`guard` 8（私网拒绝 / 空 allowlist 拒绝 / 越权 host 拒绝 / 非 https 拒绝 / 重定向拒绝 / 显式 `allow_private` 放行 / 签名头存在且 HMAC 正确 / 未配置 auth scheme 拒绝） |
| CT（控制面） | `apps/broker_meta/test/broker_meta_SUITE.erl` | **12 → 13 例**：冻结表断言改为 13 表；新增 `push_config_crud_and_tenant_isolation`（CRUD + version 单调 + 跨租户不可见） |
| 全量回归 | `rebar3 ct` | **973/973、63 套件**（基线 952/62，零 FAILED；净增 = 新套件 20 + `broker_meta_SUITE` +1）。**2026-11-28 增量**：`a2a_stream_push_SUITE` 20→22（`push` 组 5→7，见 §4.16.3 末条「退避属于一条投递」），全量 **1996/1996** |
| 静态门禁 | `rebar3 dialyzer` / `rebar3 xref` / 两种 release | dialyzer **0 warning**；xref 除既有 unused-export 外无新告警；`rebar3 release` 与 `rebar3 as quic release` 均成功，`lib/` 含 `a2a_push`/`a2a_push_auth`/`a2a_push_worker`/`a2a_stream`。**2026-11-28 增量**：dialyzer 仍 **0**（`arm/disarm` 的定时器取消在 `disarm/1` 里做，dialyzer 能看见 `timer` 字段既有 `undefined` 也有 `reference()` 两个分支）；xref **365 不变** |
| 真实客户端 | `curl`（下节原文） | **15 条**请求/响应原文 + 1 个本地 webhook receiver 收到的 POST |

### 4.16.6 `curl` 实测（2026-11-12，证据节点 127.0.0.1:18094 + webhook receiver 127.0.0.1:18095/18096）

节点配置：`task_shards => 4`、`task_reliability => fsync`、`task_auto_complete => false`、`sse_heartbeat_ms => 3000`、`push_enabled => true`、`push_allow_http => true`、`egress_allowlist => [#{host => <<"127.0.0.1">>, allow_private => true}]`、`push_tenant_allowlist => #{<<"t1">> => [#{host => <<"127.0.0.1">>, allow_private => true}]}`、`push_auth_secrets => #{<<"hmac-sha256">> => #{secret => <<"evidence-secret">>, header => none}}`、`push_max_attempts => 2`、`push_base_backoff_ms => 50`、`push_ttl_ms => 30000`，用户 `s9c-evidence`（tenant `t1`）。receiver 1 固定回 200、receiver 2 固定回 500。

```
$ curl -sS -N -D - -X POST http://127.0.0.1:18094/ \
    -H 'Content-Type: application/json' -H 'A2A-Version: 1.0' \
    -H 'Authorization: Bearer s9c-evidence-token' \
    -d '{"jsonrpc":"2.0","id":2,"method":"SendStreamingMessage","params":{"message":{
         "messageId":"m-sse","role":"ROLE_USER","contextId":"ctx-sse",
         "parts":[{"text":"stream me"}]}}}'
HTTP/1.1 200 OK
transfer-encoding: chunked
connection: keep-alive
content-type: text/event-stream
cache-control: no-cache

data: {"id":2,"jsonrpc":"2.0","result":{"_meta":{"unified-mq":{"kind":"task","seq":1}},
  "task":{"contextId":"ctx-sse","history":[{"contextId":"ctx-sse","messageId":"m-sse",
  "parts":[{"text":"stream me"}],"role":"ROLE_USER","taskId":"aFs2j6HItBT957-tSHelsA"}],
  "id":"aFs2j6HItBT957-tSHelsA","status":{"state":"TASK_STATE_SUBMITTED",
  "timestamp":"2026-11-12T03:23:24.993Z"}}}}

: ping

: ping
```

```
$ 本地 webhook receiver 在 CancelTask 后收到的 POST（receiver 1，200）：
POST /hook-ok
x-a2a-config-id: TxPb2ANVDxDx
x-a2a-nonce: +1z0xuCxhY3G4chNaCfcfw==
x-a2a-signature: sha256=1cec33692259a207ce0fcfc6b93829afed2e302be91cc1168864e9760dfc2eb0
x-a2a-task-id: UV-BCkhOYdHpPkCTYmkkZA
x-a2a-timestamp: 1794453819547
body: {"_meta":{"unified-mq":{"kind":"statusUpdate","seq":2}},"statusUpdate":{"contextId":"ctx-s9c",
       "final":true,"status":{"state":"TASK_STATE_CANCELED","timestamp":"..."},"taskId":"..."}}
```

| # | 请求 | 响应 / 观测 |
|---|---|---|
| 1 | `SendMessage`（`task_auto_complete=false`） | `200`，`result.task.status.state = TASK_STATE_SUBMITTED` |
| 2 | `SendStreamingMessage` | `200` + `text/event-stream`，一帧 `data:`（`kind=task`、`seq=1`）后跟 `: ping` 心跳（上） |
| 3 | `SubscribeToTask <id>`（已终态/无新事件） | 首帧 `data:` 是 offset 0 的**历史重放**（与 #1 的 Task 逐字段一致），随后 `: ping` |
| 4 | `SubscribeToTask` 未知 id | **`404`** `{"error":{"code":-32001,"message":"Task not found"}}` |
| 5 | `CreateTaskPushNotificationConfig`（`url=…:18095/hook-ok`、`scheme=hmac-sha256`） | `200`，服务端生成 `id = TxPb2ANVDxDx`，回显 `taskId`/`tenant`/`url`/`authentication` |
| 6 | `GetTaskPushNotificationConfig` | `200`，与 #5 的 config 逐字段相同 |
| 7 | `ListTaskPushNotificationConfigs` | `200`，`result.configs` 含该条 |
| 8 | `CancelTask` | `200`，`status.state = TASK_STATE_CANCELED` |
| 9 | （异步）webhook POST | receiver 收到 `POST /hook-ok`：`x-a2a-*` 头齐全（含 HMAC 签名），body 是 `statusUpdate`，`final=true`（上） |
| 10 | `DeleteTaskPushNotificationConfig` | `200`，`result = {}` |
| 11 | `CreateTaskPushNotificationConfig`（`url=http://10.0.0.5/hook`，不在白名单） | `200` —— **配置写入不校验**，SSRF 校验在投递路径（§4.16.1） |
| 12 | `CancelTask` 该 Task | `200`；节点日志 `a2a push skipped t1/…: {guard_refused,host_not_allowlisted}`——**从未拨号** |
| 13 | `CreateTaskPushNotificationConfig`（`url=…:18096/hook-fail`，receiver 固定回 500）→ `CancelTask` | `200`；receiver 收到 **2** 次 `POST /hook-fail`（`push_max_attempts=2`），两次签名头相同 |
| 14 | `a2a_push_worker:stats/0`（同节点 rpc） | `#{pending => 0, dropped => 1, failed => 1, delivered => 0}`（1 次失败 + 1 次耗尽丢弃） |
| 15 | 同节点读取 `$a2a/push/dlq/t1` | 恰一条，`partition=2 offset=3`，`message_id = <taskId>`，payload `{"_meta":{"unified-mq":{"kind":"pushDlq"}},"attempts":2,"configId":"02RdUqVf_l88","reason":"{unexpected_status,500}","taskId":"…","url":"127.0.0.1"}` |

### 4.16.7 已声明的限制 / 边界

- **Push 默认关闭**：`push_enabled => false` 是出厂值；关闭时推送四方法回 `-32003`。`push_allow_http => true` 只为本地 receiver 证据，生产应保持 `https` 且 `egress_allowlist` 非空。
- **scheme 必须是运维配好的键**：客户端声明未配置的 scheme 会被**跳过**（`auth_not_configured`），不降级为明文投递。
- **DLQ 无消费者进程**：耗尽后写进 `$a2a/push/dlq/<tenant>` 即结束；谁订阅谁负责，Broker 不自动重投。
- **SSE 无中间快照 resync**：目前靠「重订阅 offset 0 重放」；`sse_max_duration_ms` 到点关流，客户端自行重连。
- **仍是单节点**：`SubscribeToTask`/Push 都在 Task 的 owner 节点（本地 shard ETS）；跨节点访问是 S9-C+ 演进位。
- **失败路径计数器仍未加**：`a2a_push_dlq` / `a2a_stream_*` 等键**不加**（S9-F 定稿，见 `docs/security.md` §12.1 第 17 条）；S9-C 只 `logger`。
- **默认仍不监听**：`listeners => []`。18094/18095/18096 只是本次证据端口。

---

## 4.17 S9-D 追加（2026-11-12）：MCP 2026-07-28 前端（Broker 作网关）

**是什么**：`broker_proto_mcp` 把 **MCP `2026-07-28`** 接到统一消息内核，形态是**网关**而不是 MCP Server 执行体：

1. **原语透传**（ADR-027 §D2）：`tools/*`、`resources/*`、`prompts/*`、`completion/complete` 的请求原文发布到 `$mcp/<method>`，后端把结果发布到网关注入的 `$mcp/reply/<tenant>/<token>`；网关只做「门控 → 发布 → 取回 → 补客户端 id」。**Broker 不解释工具/资源/prompt 的语义**（R-B1）。
2. **本地方法**（ADR-027 §D3/§D5）：`server/discover` 由配置（`features`）直接组装；`subscriptions/listen` 映射成内核分区上的瞬态读者，转发 `notifications/<name>`。
3. **两个前端共用一个协议层**：`mcp_dispatch`（信封/`_meta`/路由）、`mcp_route`（method→feature）、`mcp_discover`、`mcp_sub`（listen filter）、`mcp_stream`（call/listen 的流循环）与传输无关；HTTP（`mcp_rpc`/`mcp_conn`/`mcp_listener`，SSE sink）与 stdio（`mcp_stdio`，newline sink）只差成帧与长活订阅的宿主。**无状态**：没有 `initialize` 握手、没有 `Mcp-Session-Id`、没有 GET 流、没有 `Last-Event-ID` 续传；版本与能力逐请求走 `_meta`。

### 4.17.1 方法能力矩阵

| 方法 | 状态 | 语义要点 |
|---|---|---|
| `server/discover` | **本地实现** | 返回 `resultType`、`supportedVersions`（`2026-07-28`）、`capabilities`（由 `features` 推导）、`_meta.io.modelcontextprotocol/serverInfo`、`ttlMs`（`discover_ttl_ms`，默认 3600000）、`cacheScope: public`；`instructions` 仅在配置时输出。不发布到内核 |
| `subscriptions/listen` | **本地实现（长活流）** | 第一帧固定 `notifications/subscriptions/acknowledged`（`subscriptionId` = 请求 id），其后转发客户端订阅的通知；`sse_max_duration_ms` 到点回成功 response（`resultType: complete`）再关流（Graceful Closure） |
| `tools/list`、`tools/call` | **透传（`tools` feature）** | `call` 的 `Mcp-Name` 映 `params.name` |
| `resources/list`、`resources/templates/list`、`resources/read` | **透传（`resources`）** | `read` 的 `Mcp-Name` 映 `params.uri` |
| `prompts/list`、`prompts/get` | **透传（`prompts`）** | `get` 的 `Mcp-Name` 映 `params.name` |
| `completion/complete` | **透传（`completions`）** | — |
| `initialize` | **不支持** | 2026-07-28 已无握手；按未知方法 → **404 + `-32601`** |
| `sampling/*`、`elicitation/*` | **明确拒绝** | server→client 方向；→ **404 + `-32601`**，`data.reason` 为 `"sampling is not supported"` / elicitation 同形（R-B2） |
| 其余任何 method | **不支持** | **404 + `-32601`** |
| 未广告 feature 下的方法 | **门控** | **404 + `-32601`**，`data = {reason:"feature not advertised", feature:<name>}`（见 §4.17.7 #25；ADR-027 原文写 200，落地为 404，见执行计划偏差 2） |

### 4.17.2 Streamable HTTP 门禁顺序与错误映射

单端点（`path`，默认 `/`），**仅 POST**；固定顺序、先传输后信封：

| 顺序 | 门禁 | 失败响应 |
|---|---|---|
| 1 | `Origin`（若存在）必须是 loopback 或 `allowed_origins` 之一 | **403**，**无 body** |
| 2 | `Accept` 必须同时含 `application/json` 与 `text/event-stream`（或 `*/*`） | **406**，无 body |
| 3 | 方法必须是 POST（GET/DELETE 等） | **405** + `Allow: POST` |
| 4 | `Content-Type` 基类型必须是 `application/json` | **415**，无 body |
| 5 | `MCP-Protocol-Version` 必填且 == body `_meta` 版本 | **400 + `-32020`**（缺失与不等同判） |
| 6 | `Mcp-Method` 必填且 == body `method` | **400 + `-32020`** |
| 7 | `Mcp-Name` 必填（仅 `tools/call`/`resources/read`/`prompts/get`）且 == body 值（`=?base64?…?=` 哨兵先解码） | **400 + `-32020`** |
| 8 | 认证（`broker_security` 不透明 bearer token） | **401** + `WWW-Authenticate: Bearer realm="mcp"`，无 body |
| 9 | 信封（`jsonrpc`/`method`/`id`；`id` 必须是 string 或 integer，**`null` 非法**） | **400 + `-32700`/`-32600`** |
| 10 | `_meta` 必填：`protocolVersion` 在 `supportedVersions` 内，否则 `-32022`；`clientCapabilities` 必填，缺 → `-32602` | **400** |
| 11 | 路由：未知/未广告/`sampling`/`elicitation` | **404 + `-32601`** |
| 12 | 参数校验（listen 的 `notifications` 必须是对象等） | **400 + `-32602`** |

HTTP 状态映射是 MCP 局部覆盖（不改 `agent_rpc_error` 的 A2A 语义）：`method_not_found → 404`，`invalid_params`/`invalid_request`/`parse_error → 400`，其余走 `agent_rpc_error:http_status/1`（`internal_error → 500`、`unsupported_protocol_version → 400`）。**通知 POST**（无 `id`）不校验 5–7 三个镜像头（spec 未定义），过 Origin/Accept/Content-Type/认证后回 **202 无 body**。

### 4.17.3 一次透传调用的总线协议

```
客户端 ──POST tools/call──► mcp_rpc（门禁）──► mcp_dispatch:route
   └─ 生成 token / replyTo = $mcp/reply/<tenant>/<token>
   └─ 记录 reply 分区的 tail（发布前）为读起点
   └─ 发布 $mcp/tools/call：payload = 客户端 JSON-RPC 原文 + _meta.unified-mq = {replyTo, requestToken, tenantId}
        └─► 后端（任意语言）：读该 destination，把结果发布到 replyTo
              _meta.unified-mq.kind = rpcResult（缺省）→ 终止帧 {"result":…} 或 {"error":{…}}
                                     = progress   → notifications/progress（token 取请求 _meta.progressToken）
                                     = notification → notifications/<payload.method>
   └─ mcp_stream：瞬态读者（subscribe 分区邮箱 + read_from/3，不建 SubRef、不 pin retention）
        终止帧 → 覆盖客户端 id → 关流；request_timeout_ms 到点 → -32603 + data.reason="timeout"
```

- 请求消息是普通 `#broker_message{}`：`payload_encoding = json`、`persistence = durable`、`reliability = request_reliability`（默认 `fsync`）、分区由 `broker_router_hash:route/3` 求得；`headers` 里另放 `reply_to`/`tenant_id`/`request_token` 供 Erlang 消费者免解析 JSON。
- **SSE 响应头**：`content-type: text/event-stream`、`transfer-encoding: chunked`、`cache-control: no-cache`、`x-accel-buffering: no`；每个 `data:` 帧是一个完整 JSON-RPC 对象（进度/通知是 Notification，终止帧是带客户端 `id` 的 Response）。
- 后端回什么 `id` 都不影响关联：网关在终止帧上用客户端自己的 `id` 覆盖。
- `server/discover` **不发布**，直接单帧 `application/json` 200（不是 SSE）。

### 4.17.4 `subscriptions/listen`

`params.notifications` 的字段映射到内核目的地（`mcp_sub:plan/1`）：

| 请求字段 | 内核目的地 | 转发方法 |
|---|---|---|
| `toolsListChanged: true` | `$mcp/notify/tools/list_changed` | `notifications/tools/list_changed` |
| `promptsListChanged: true` | `$mcp/notify/prompts/list_changed` | `notifications/prompts/list_changed` |
| `resourcesListChanged: true` | `$mcp/notify/resources/list_changed` | `notifications/resources/list_changed` |
| `resourceSubscriptions: [uri]` | `$mcp/notify/resources/updated/<uri>` | `notifications/resources/updated`（`params.uri` 由目的地回填） |

- **第一帧必须是 ack**，`_meta.io.modelcontextprotocol/subscriptionId = <listen 请求 id>`；`notifications` 字段只回显网关**实际同意**的子集（未广告/无法路由的项被丢掉，ack 里不出现）。
- 之后每条转发的通知都带同一 `subscriptionId`；后端发布到通知 destination 的 **payload 就是通知 params 对象**（网关只补 `_meta.subscriptionId`，不重写 payload）。
- 关流条件：客户端断开 / 到达 `sse_max_duration_ms`（回 `resultType: complete` 的成功 response 再关）/ 单帧超 `sse_max_event_bytes`（先发 `-32603` 再关）。空闲期按 `sse_heartbeat_ms` 发 `: ping` 注释行。
- **瞬态读者**：`broker_queue:subscribe/2` + `read_from/3`，读起点是订阅前的分区 tail；不建 SubRef、不写 cursor、不 pin retention（承 ADR-025 §D7）。

### 4.17.5 stdio 前端

- **成帧**：一行一条 JSON-RPC（`io:get_line/1`，trim 后按行解码）；`stdout` 只用 `io:put_chars(standard_io, …)` 写协议帧；坏 JSON 回 `-32700`，**不回**任何非协议文本。
- **身份**：stdio 没有 header/凭据通道，固定 `agent_rpc_auth:anonymous()`（默认租户，默认 `t0`）；信任边界是「谁能启动这个进程」。
- **长活订阅**：`subscriptions/listen` 在 **子进程**（`spawn_link`）里跑 `mcp_stream:run_stdio/2`，与主读循环共享 stdout；主循环继续读其他行。`notifications/cancelled`（`params.requestId`）按 listen 请求 id 给子进程发 `mcp_cancel`，由子进程的 `after` 子句退订。
- **EOF** = 优雅退出：主循环 `shutdown/1` 给所有订阅子进程发取消信号后返回。
- **stdout 纯净性由部署保证**：默认 `logger` handler 写 `standard_io`；生产 stdio 部署必须把 `default` handler 换到 `standard_error`（OTP 不允许原地改 `type`，需 `remove_handler` + `add_handler`）。本 app **不**自建 handler，也不在启动时校验（偏差 13）。

### 4.17.6 证据

| 类型 | 位置 | 规模 |
|---|---|---|
| CT（HTTP） | `apps/broker_proto_mcp/test/mcp_listener_SUITE.erl` | **32 例**：`discover` 6（本地回答 / capabilities 随 features / instructions+缓存提示 / 缺版本 / 版本不支持 / 缺 clientCapabilities）、`headers` 13（401 / 405 / 错 path 404 / Origin 403 / loopback 放行 / Accept 406 / Content-Type 415 / 缺版本头 / 方法头不匹配 / name 必填与校验 / base64 哨兵 / 坏 JSON / 通知 202）、`call` 9（往返 / 进度+结果 / 透传通知 / 后端 error / 超时 / name 头 / 未知方法 404 / 未广告 404 / sampling 拒绝）、`stream` 4（ack-first / tools list_changed / resource updated / 时长上限优雅关流），全部 `port => 0` |
| CT（stdio） | `apps/broker_proto_mcp/test/mcp_stdio_SUITE.erl` | **10 例**：`protocol` 8（discover / 未知方法 / 坏 JSON / 通知无输出 / 缺版本 / 调用往返 / ACL 拒绝 / EOF 退出）、`subscription` 2（ack + 转发 / cancel 结束子进程） |
| 全量回归 | `rebar3 ct` | **1015/1015、65 套件**（基线 973/63；净增 = 32 + 10，零 FAILED） |
| 静态门禁 | `rebar3 dialyzer` / `rebar3 xref` / 两种 release | dialyzer **0 warning**；xref 除既有 unused-export 外无新告警；`rebar3 release` 与 `rebar3 as quic release` 均成功，`lib/` 含 `broker_proto_mcp-0.1.0` |
| 真实请求 | `curl` + 一个假后端进程（读 `$mcp/<method>`、按协议回 progress/result 与通知） | **HTTP 24 条** + **stdio 6 行**（下节原文） |

### 4.17.7 `curl` 实测（2026-11-12，证据节点 `127.0.0.1:18096`）

节点配置：`listeners => [#{port => 18096}]`、`features => [tools, resources, prompts, completions]`、`require_auth => true`、`sse_heartbeat_ms => 3000`、`request_timeout_ms => 5000`、`sse_max_duration_ms => 4000`；用户 `mcp-evidence`（tenant `t1`，token `mcp-evidence-token`）。公共请求头为 `Content-Type: application/json`、`Accept: application/json, text/event-stream`、`MCP-Protocol-Version: 2026-07-28`、`Authorization: Bearer mcp-evidence-token`，body 的 `_meta` 带 `protocolVersion` 与 `clientCapabilities`。

```
$ curl -sS -D - -X POST http://127.0.0.1:18096/ \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2026-07-28' -H 'Mcp-Method: server/discover' \
    -H 'Authorization: Bearer mcp-evidence-token' \
    -d '{"jsonrpc":"2.0","id":"d1","method":"server/discover","params":{"_meta":{…}}}'
HTTP/1.1 200 OK
connection: keep-alive
content-length: 295
content-type: application/json

{"id":"d1","jsonrpc":"2.0","result":{"_meta":{"io.modelcontextprotocol/serverInfo":{"name":"unified-mq","version":"0.1.0"}},"cacheScope":"public","capabilities":{"completions":{},"prompts":{},"resources":{},"tools":{}},"resultType":"complete","supportedVersions":["2026-07-28"],"ttlMs":3600000}}
```

```
$ curl -sS -N -D - -X POST http://127.0.0.1:18096/ \
    -H 'Mcp-Method: tools/call' -H 'Mcp-Name: echo' \
    -H '…公共头…' \
    -d '{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"echo",
         "arguments":{"text":"hi"},"_meta":{…,"progressToken":"p-1"}}}'
HTTP/1.1 200 OK
transfer-encoding: chunked
connection: keep-alive
content-type: text/event-stream
cache-control: no-cache
x-accel-buffering: no

data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"message":"backend working on tools/call","progress":1,"progressToken":"p-1","total":2}}

data: {"id":7,"jsonrpc":"2.0","result":{"_meta":{"io.modelcontextprotocol/serverInfo":{"name":"unified-mq","version":"0.1.0"}},"content":[{"text":"backend echo: tools/call","type":"text"}],"isError":false}}
```

```
$ curl -sS -N http://127.0.0.1:18096/ … 'Mcp-Method: subscriptions/listen' \
    -d '{"jsonrpc":"2.0","id":"sub-1","method":"subscriptions/listen","params":{
         "notifications":{"toolsListChanged":true},"_meta":{…}}}'
data: {"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"sub-1"},"notifications":{"toolsListChanged":true}}}

# 另起一条连接触发 tools/call(name=emit-list-change)，假后端发布 $mcp/notify/tools/list_changed：
data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"sub-1"},"reason":"tools changed"}}

: ping
```

```
# sse_max_duration_ms=4000：到点先回成功 response，再关流（Graceful Closure）
data: {"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"sub-2"},"notifications":{"promptsListChanged":true,"toolsListChanged":true}}}

: ping

data: {"id":"sub-2","jsonrpc":"2.0","result":{"_meta":{"io.modelcontextprotocol/subscriptionId":"sub-2"},"resultType":"complete"}}
```

**stdio 会话**（同一节点配置改成 `stdio_enabled => true`、`listeners => []`，输入 6 行，stdout 原文）：

```
{"id":"s1","jsonrpc":"2.0","result":{"_meta":{"io.modelcontextprotocol/serverInfo":{"name":"unified-mq","version":"0.1.0"}},"cacheScope":"public","capabilities":{"completions":{},"prompts":{},"resources":{},"tools":{}},"resultType":"complete","supportedVersions":["2026-07-28"],"ttlMs":3600000}}
{"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"s2"},"notifications":{"toolsListChanged":true}}}
{"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":"s2"},"reason":"tools changed"}}
{"id":"s3","jsonrpc":"2.0","result":{"_meta":{"io.modelcontextprotocol/serverInfo":{"name":"unified-mq","version":"0.1.0"}},"content":[{"text":"backend echo: tools/call","type":"text"}],"isError":false}}
{"error":{"code":-32601,"message":"Method not found"},"id":"s4","jsonrpc":"2.0"}
{"error":{"code":-32700,"message":"Parse error"},"id":null,"jsonrpc":"2.0"}
```

输入的 6 行依次是：`server/discover`（`s1`）、`subscriptions/listen`（`s2`，`toolsListChanged`）、`tools/call name=emit-list-change`（`s3`）、`notifications/cancelled requestId=s2`、未知方法（`s4`）、坏 JSON。stdout **只有上面 6 个协议帧**；同一次运行的日志在 **stderr**（`STDIO_READY`、`mcp evidence backend up …`、`SIGTERM received`），证实「stdout-only」在正确配置 logger 后成立。

| # | 请求 | 响应 / 观测 |
|---|---|---|
| 1 | `server/discover` | `200`，`capabilities` 四对象齐全、`ttlMs=3600000`、`cacheScope=public`（上） |
| 2 | `tools/call` + `progressToken` | `200 text/event-stream`；先 `notifications/progress`，后终止帧 `result`（上） |
| 3 | `tools/nope`（未知方法） | **`404`** `-32601` `{"error":{"code":-32601,"message":"Method not found"}}` |
| 4 | `initialize` | **`404`** `-32601`（无握手） |
| 5 | `sampling/createMessage` | **`404`** `-32601`，`data.reason="sampling is not supported"` |
| 6 | 缺 `MCP-Protocol-Version` 头 | **`400`** `-32020` `MCP-Protocol-Version header is required` |
| 7 | `MCP-Protocol-Version: 2025-06-18` vs body `2026-07-28` | **`400`** `-32020` `…does not match the request body` |
| 8 | 头与 body 同为 `2025-06-18` | **`400`** `-32022`，`data={supported:["2026-07-28"],requested:"2025-06-18"}` |
| 9 | `Mcp-Name: other` vs body `name=echo` | **`400`** `-32020` `Mcp-Name header does not match the request body` |
| 10 | body `_meta` 缺 `clientCapabilities` | **`400`** `-32602`，`data.reason="missing _meta.io.modelcontextprotocol/clientCapabilities"` |
| 11 | `id: null` | **`400`** `-32600`（MCP 的 `id` 不接受 `null`） |
| 12 | 无 `Authorization`（头/体一致） | **`401`**，`www-authenticate: Bearer realm="mcp"`，无 body |
| 13 | `Accept: application/json`（无 SSE） | **`406`**，无 body，`connection: close` |
| 14 | `GET /` | **`405`** + `allow: POST`，无 body |
| 15 | `Origin: http://evil.example` | **`403`**，无 body（DNS-rebinding 防御） |
| 16 | `Content-Type: text/plain` | **`415`**，无 body |
| 17 | 通知 POST（`notifications/cancelled`） | **`202`**，`content-length: 0` |
| 18 | 错误 token | **`401`**，与 #12 同形 |
| 19 | 坏 JSON（请求头未带版本，先到解析） | **`400`** `-32700` `{"error":{"code":-32700,"message":"Parse error"},"id":null,"jsonrpc":"2.0"}` |
| 20 | `subscriptions/listen`（`toolsListChanged`） | `200 text/event-stream`：ack → 通知 → `: ping`（上） |
| 21 | 触发 `tools/call name=emit-list-change` | 自己的流：一帧终止 `result`（无 progressToken 时无进度帧） |
| 22 | 同一 listen（`sse_max_duration_ms=4000`） | ack → `: ping` → `resultType: complete` 后关流（上） |
| 23 | stdio 会话（6 行） | stdout 6 个协议帧、日志全在 stderr（上） |
| 24 | `features => []` 时 `server/discover` | `200`，`capabilities: {}`（诚实空） |
| 25 | `features => []` 时 `tools/list` | **`404`** `-32601`，`data={reason:"feature not advertised",feature:"tools"}` |

### 4.17.8 已声明的限制 / 边界

- **默认零端口**：`listeners => []`、`stdio_enabled => false`。18096 只是本次证据端口；8082 是设计示例，不由本 app 出厂占用。
- **不做 MCP Server 的活**：工具参数校验、资源内容、prompt 模板、`sampling`/`elicitation` 回调都在网关之外（R-B1/R-B2）。
- **无状态**：没有 `initialize`、会话 id、GET 流、断点续传；每个请求自带版本与客户端能力。
- **通知 POST 的镜像头不校验**：spec 未定义，网关只做传输/认证门禁后回 202。
- **`Mcp-Param-*`（源自 `x-mcp-header`）不强制**：网关没有后端 `inputSchema`，无法判断这些头是否该出现；能力矩阵按「accepted, not enforced」记录。
- **SSE 只有一个时长上限**：`sse_max_duration_ms`；没有 pending-bytes / send-timeout 闸门，慢客户端靠 socket 缓冲自然反压（ADR-025 §D7 的 `sse_max_pending_bytes` 未落地）。
- **stdio 不做认证**：身份固定为匿名（默认租户）；进程访问权即凭据。stdout 纯净性依赖部署把 logger 指向 stderr。
- **单节点**：reply 与 listen 都读 owner 节点的本地分区，跨节点 reply/订阅不支持（与 A2A Task 同一限制）。
- **无新增指标键**：失败只 `logger`（S9-F 定稿不加计数器，见 `docs/security.md` §12.1 第 17 条）。
- **真实 MCP 客户端证据见 §4.17.9**（`test/protocol-compatibility/s9f/mcp/`，官方 `mcp 2.3.0`）：能力协商 / 原语透传 / `subscriptions/listen` 三段的 SDK 侧原文。

---

### 4.17.9 官方 MCP SDK 客户端矩阵（S9-F，2026-11-12）

**是什么**：`test/protocol-compatibility/s9f/mcp/mcp_sdk_client.py`，用上游官方 Python SDK
`mcp 2.3.0`（dist 元数据 `LATEST_PROTOCOL_VERSION = 2026-07-28`，与 Broker 实现的版本一致）当
**真实第三方 MCP 客户端**，跑证据节点 `127.0.0.1:18096`（`features => [tools, resources, prompts,
completions]`、`require_auth => true`、用户 `mcp-evidence`/tenant `t1`）。原文输出：
[`test/protocol-compatibility/s9f/mcp/sdk_mcp.out`](../test/protocol-compatibility/s9f/mcp/sdk_mcp.out)。
三阶段分别对应 §4.17.1 的「本地方法」「原语透传」「长活流」。

| SDK 阶段 | 调用 | 官方 SDK 观测 | 落到本实现的哪一条 |
|---|---|---|---|
| A 能力协商 | `Client(mode="auto")` → SDK 自探一次 `server/discover` 并 adopt | `protocol_version=2026-07-28`；`server_info: name='unified-mq', version='0.1.0'`；`capabilities={prompts:{}, resources:{}, tools:{}, completions:{}}`；`instructions: None`；随后 `list_tools()` 解析出 `['emit-list-change']` | §4.17.1 `server/discover` 本地回答 + `_meta.io.modelcontextprotocol/serverInfo`（**由 SDK 从 Broker 的 discover 回复解析，非自报**） |
| B 透传调用 | `mode="2026-07-28"` 直接 adopt（2026 无握手），`list_tools` / `list_resources` / `list_prompts` | 每个结果都带 `_meta.io.modelcontextprotocol/serverInfo`、`ttl_ms=3600000`、`cache_scope=public`、`result_type=complete`；`resources/prompts` 为空数组 | §4.17.3 一次透传调用的总线协议（补 `serverInfo` 的 `with_server_info/1`） |
| B 进度 + 结果 | `call_tool("emit-list-change", {"topic": ...}, progress_callback=…)` | 先 `notifications/progress`（`progress=1.0/2.0`），再终止 `result`（`content[0].text="backend echo: tools/call"`、`is_error=false`） | §4.17.1 `tools/call` 透传（`notifications/progress` 取请求 `_meta.progressToken`） |
| B 未知工具名 | `call_tool("does-not-exist", {})` | SDK 打印 `Tool does-not-exist not listed by server, cannot validate any structured content`，**随后透传成功** | **R-B1 的实测证明**：网关不校验工具名，任意 name 原样发布到 `$mcp/tools/call`，由后端决定；假后端对任意名字都回包，这正是透传网关该有的行为 |
| C 长活流 | `client.listen(tools_list_changed=True)` | `honored: tools_list_changed=True prompts_list_changed=None resources_list_changed=None resource_subscriptions=None`（只回显网关同意的子集）；另一客户端触发 `emit-list-change` 后本流收到 `ToolsListChanged()` 事件；客户端退出时流被 Broker 优雅关闭 | §4.17.4 `subscriptions/listen`（ack-first、honored 子集、转发 `notifications/tools/list_changed`、Graceful Closure） |

**2026-07-28 无状态在 SDK 侧的两种读法**（都要如实记录）：

- `mode="2026-07-28"`（pin）：SDK 不探测，直接 adopt 一个最小 discover 结果，所以进 `__aenter__`
  时 `server_capabilities={}`、`server_info=None`。这不是 Broker 没给能力，而是**该版本协议把
  `serverInfo` 标记成可选**，SDK 对「没探过」的会话如实报空——真正的协商证据在阶段 A 的
  `mode="auto"`。
- `mode="auto"`：SDK 真的发一次 `server/discover`、解析回复并 adopt，能力矩阵（tools/resources/
  prompts/completions 四个对象、无 `list_changed`/`subscribe` 子能力）即 Broker `features` 配置的
  忠实投影。

**版本一致性**：`assert LATEST_PROTOCOL_VERSION == "2026-07-28"` 是客户端脚本自带的门禁；SDK 升版时
该断言先失败，证据不会静默地拿错版本跑。

---

## 4.18 S9-E 追加（2026-11-12）：ACP v1 前端（Broker 作 ACP Client，仅 stdio）

**范围**：`broker_proto_acp`。语义 = **Broker 是 ACP Client，Agent 是 Broker 的本地子进程**（ADR-026 §D5、convergence report §7.1 ACP 侧）。与 MCP（S9-D）相反：MCP 里 Broker 是网关/Server 端、原语透传给远程 server；ACP 里 Broker 是 Client 端，主动向本地 agent 子进程发 `initialize` / `session/new` / `session/prompt`，只接一个强制回调 `session/request_permission`。**仅 stdio**：没有 HTTP/WebSocket listener，没有 `listeners` 配置项，agent 路径由运维在 `agents` 里声明、绝不由远程请求指定。

### 4.18.1 方法与能力矩阵

| 方向 | 方法 | 实现 | 行为 |
|---|---|---|---|
| Client→Agent（Broker 发起） | `initialize` | ✅ 本地实现 | 发 `protocolVersion=1` + `clientCapabilities={}` + `_meta.unified-mq`（`role=client`、`version=1`、`fs/terminal/elicitation=false`）；校验回包 `protocolVersion`，不匹配 → `stop=unsupported_protocol_version` 且**不发** `session/new` |
| | `session/new` | ✅ 本地实现 | 带 `cwd`（来自 agent 配置）+ `mcpServers=[]`，取回 `sessionId`；Broker 用它作后续目的地与状态机锚点 |
| | `session/prompt` | ✅ 本地实现 | 写 `$acp/in/<agent>` → 瞬态读者按 destination 过滤后回读 → 异步发给 agent；结果经 `$acp/session/<id>` 的 turn 投影（含 `stopReason`）送达 |
| Agent→Client（Agent 回调） | `session/request_permission` | ✅ **唯一实现** | 交 `acp_policy`（默认拒绝 + allowlist + 超时）裁决；授权选 `allow_once` 优先、`allow_always` 次之、否则首个 `optionId`；**每次决策**写 `$acp/permission`（transient/`os_buffer`）；拒绝 → `outcome=cancelled`、会话置 `gone`、`stop=refusal` |
| | `fs/read_text_file`、`fs/write_text_file`、`fs/create_directory` | ⛔ 回 `-32601` | `data.reason="capability not advertised"`；**保持会话**（不因单个未支持能力销毁会话，见落地偏差 1） |
| | `terminal/create`、`terminal/output`、`terminal/wait`、`terminal/kill`、`terminal/release` | ⛔ 回 `-32601` | 同上 |
| | `session/request_escalation`（elicitation） | ⛔ 回 `-32601` | 同上 |
| 取消 | `session/cancel`（notification） | ✅ | Client→Agent 方向转发；Broker 侧 turn 投影记 `stopReason=cancelled`，会话回 `ready` |
| 数据面 | `session/update`（notification） | ✅ | Agent→Client 折叠为 turn 投影写 `$acp/session/<id>` |

`clientCapabilities` 恒为空对象 `{}`：Broker 作为 Client 不代理任何文件系统 / 终端 / 提权副作用，全部由编辑器/人 侧原 ACP Client 负责——Broker 只是把 agent 接进内核消息面。`_meta.unified-mq` 显式声明 `fs/terminal/elicitation=false`，与「不广告 = 不承诺」一致。

### 4.18.2 目的地（数据面）

| 目的地 | 方向 | reliability | 承载 |
|---|---|---|---|
| `$acp/in/<agent>` | 入站（生产者→agent 读者） | `os_buffer` | `session/prompt` 请求体（`sessionId` + `prompt` content blocks） |
| `$acp/session/<sessionId>` | 出站（agent→消费者） | `os_buffer` | `session/update` 折叠的 turn 投影（`stopReason`、`counts`、`updates` 全文） |
| `$acp/permission` | 出站（审计） | `os_buffer` | 每次 `session/request_permission` 裁决（请求上下文 + `decision` + 匹配到的 allowlist 条目） |

三者都经 `broker_router_hash:route/3` + `broker_queue:append/3`，与 `$mcp/*` 同一内核消息面。`$acp/session/*` 与 `$acp/permission` 可能与 `$acp/in/<agent>` 同分区，故瞬态读者**必须按 destination 过滤**——只把 `in_destination(name)` 当 prompt，绝不回读自身发布的会话/审计消息（否则自激 prompt 循环）。

### 4.18.3 配置面

`config/sys.config.src` 的 `broker_proto_acp` 段（默认空、开箱不跑任何 agent）：

```erlang
{broker_proto_acp, [
  {agents, []},                 %% 空 = 干净启动但不跑 agent；每条是一个子进程 spec
  {permission_policy, #{
      default      => deny,     %% 默认拒绝 + allowlist + 无等待
      allow        => [],       %% allowlist：#{tool, title}，两轴都须匹配，`any` 通配
      timeout_ms   => 30000,    %% ElapsedMs > timeout_ms 判超时拒绝
      notify_dest  => <<"$acp/permission">>  %% 审计目的地（transient/os_buffer）
  }},
  {supported_protocol_version, 1}
]}.
```

每个 `agents` 条目是 `broker_proto_acp_sup` 启动的一个子进程完整 spec：`#{name => my-agent, command => "/abs/path/agent", args => ["--stdio"], env => [{"K","V"}], cwd => undefined, restart => temporary}`。**`command` 必须绝对路径、无 shell**（`acp_port` 用 `spawn_executable` 直接起，不经 `/bin/sh`，配置里的路径/元字符无法变成命令注入）。`restart => temporary`：一个 agent 崩溃永不重启（重启策略由运维在编排层决定）。`agents` 非良构 map 列表或 allowlist 条目命名非 binary 时，`broker_proto_acp_app:start/2` **启动即拒绝**（一个 misconfig 不该拖到运行期才变成不透明的 spawn 失败）。**无 `require_auth`**：ACP stdio 的信任边界是 OS 级进程访问（同 `mcp_stdio`），身份固定为匿名本地身份。

### 4.18.4 权限策略（`acp_policy`）

`session/request_permission` 的裁决顺序：

1. **allowlist 匹配**：请求体的 `toolCall.kind` + `toolCall.title` 与某条 `#{tool, title}` 两轴都命中（`any` 是通配，不做子串/正则）。命中即授权。
2. **超时拒绝**：`ElapsedMs > timeout_ms`（等于不算超时）直接拒绝。
3. **默认拒绝**：以上都不命中即拒——即使配置写 `default => allow` 也拒绝（冻结姿态：Broker 侧默认 deny，不放宽到「未匹配即授权」）。
4. **授权选项选择**：命中的 allowlist 里优先 `allow_once`、其次 `allow_always`、否则请求带的第一个 `optionId`。
5. **拒绝的落地**：`outcome=cancelled`，会话状态机置 `gone`，turn `stopReason=refusal`。
6. **审计**：无论授权还是拒绝，`$acp/permission` 都写一条（transient/`os_buffer`，绝不阻塞权限回合）；写失败只 `logger:error`。

### 4.18.5 真实 `acp_port` 路径证据（2026-11-12）

- **驱动**：`acp_evidence:run/0`（`/tmp/opencode/acp-evidence/src/acp_evidence.erl`）启动完整 Broker 内核（`broker_security`/`broker_storage`(wal)/`broker_router`/`broker_queue`/`broker_meta`），配置一个名为 `evidence-agent` 的假 ACP agent（`acp_port` 传输、`cwd=/home/wanli/workspace/acp-evidence`），依次跑六个场景并打印落在 `$acp/session/<sid>` 与 `$acp/permission` 的消息。数据目录在 ext4：`/home/wanli/workspace/acp-evidence/data`。
- **假 agent**：`fake_acp_agent.escript`（newline-delimited JSON-RPC，按 prompt 文本选场景，每个收到的帧 `RECV …` 打到 stderr）。`acp_port` **不设** `stderr_to_stdout`，故 agent 的 stderr 与 Broker 的协议 stdout 隔离——证据文件 `evidence.out` 是纯 turn 投影，`client_frames.log` 里的 `RECV` 行是 agent 侧回声，二者不串。
- **结果**（`evidence.out`，exit 0）：

```
== HANDSHAKE ==        state=ready   session_id=<<"acp-evidence-session">>
== plain (4 msg) ==    2×agent_message_chunk + 1×cwd + 1×agent_thought_chunk；turn stopReason=end_turn
== permission(allow) == agent 回 outcome=selected, optionId=allow；$acp/permission 记 decision=allow、匹配 #{tool=edit,title=any}
== fs probe ==         agent 发 fs/read_text_file；Broker 回 -32601 (capability not advertised)；会话保持、turn end_turn
== cancel ==           Broker 发 session/cancel；turn stopReason=cancelled；会话回 ready
== permission(deny) == agent 发 execute/rm -rf /；无 allowlist 命中 → outcome=cancelled；会话 gone；turn stopReason=refusal
```

**client→agent 帧**（`client_to_agent.jsonl`，11 帧，`initialize` 的 `clientCapabilities` 带 `_meta.unified-mq`、`session/new` 带 `cwd`+`mcpServers=[]`、4×`session/prompt`、`session/request_permission`(allow) 回 `selected`、`fs/read_text_file` 回 `-32601`、`session/request_permission`(deny) 回 `cancelled`、`session/cancel`）。

### 4.18.6 已声明的限制 / 边界

- **仅 stdio**：无 HTTP/WebSocket listener、无 `listeners` 配置项、无远程建连。ACP 远程（HTTP/WebSocket）在 ACP 规范里仍 WIP，本实现不覆盖。
- **单节点**：reply / 订阅读 owner 节点的本地分区，跨节点 reply/订阅不支持（与 MCP / A2A Task 同一限制）。
- **只做 Client 侧**：Broker 不扮演 ACP Agent（编辑器侧那端），也不做 `session/load` / `session/resume` / `session/list` / `authenticate`（v1 无鉴权方法）；agent 由运维静态声明。
- **`fs` / `terminal` / `elicitation` 全拒绝**：Broker 不代理文件/终端/提权副作用，回 `-32601` 但保持会话。
- **stdio 无认证**：信任边界是「谁能启动这个进程」，身份为匿名本地身份。
- **无新增指标键**：握手失败 / 权限拒绝 / agent 退出只 `logger`（S9-F 定稿不加计数器，见 `docs/security.md` §12.1 第 17 条）。
- **真实 ACP 客户端证据见 §4.18.8**（`test/protocol-compatibility/s9f/acp/`，官方 `agent-client-protocol 1.0.0` 当 Agent 服务端，Broker 作 Client 经生产 `acp_port` 拉起），并记录了 S9-F 因此修复的一处 wire 缺陷。

### 4.18.7 落地偏差（相对 ADR-026 §D5 冻结文本）

ADR-026 §D5 冻结文本未改，以下为「落地后修正」批注（详见 `docs/design/s9-e-execution-plan.md` 落地偏差记录）：

1. **`fs/*`、`terminal/*`、`elicitation/*` 回 `-32601` 但保持会话**（原文「不广告且回 `-32601` 并结束会话」）：实现选择不结束会话——单个未支持能力不应销毁已协商会话。证据：§4.18.5 `fs` 探针回 `-32601` 后 `session/prompt` 仍正常。
2. **`session/request_permission` 是唯一实现的 Client 回调**，其余 ACP 回调按偏差 1 拒绝；`_meta.unified-mq` 注明 `fs/terminal/elicitation=false`。
3. **`clientCapabilities` 为空对象 `{}`**，`_meta.unified-mq` 声明本 Client 不代做副作用能力。
4. **`protocolVersion` 只接受 1**：不匹配记 `stop=unsupported_protocol_version` 且**不发** `session/new`。
5. **`{line, 0}` 是非法端口选项**：`acp_port` 用 `{line, 1048576}`，超长行以 `{noeol,Chunk}` 分块到达、`feed_bytes/2` 重组；`open_port({spawn_executable,_})` 的 executable/argv/env 必须 string，`acp_port:open/1` 单点 `to_str/1` 把 binary 转 string。
6. **prompt 读者按 destination 过滤**：瞬态读者只处理 `in_destination(name)`，绝不回读自身 `$acp/session/*` / `$acp/permission`（否则自激 prompt 循环）。

### 4.18.8 官方 ACP SDK 真实客户端证据（S9-F，2026-11-12）+ 一处 wire 缺陷修复

**是什么**：`test/protocol-compatibility/s9f/acp/acp_evidence.erl` 用**生产 `acp_port` 传输**拉起
上游官方 ACP Python SDK（`agent-client-protocol 1.0.0`，顶层包名 `acp`，`PROTOCOL_VERSION=1`）当
**Agent 服务端**——即 Zed / 编辑器那一端的真身，只不过跑成一个本地子进程。Broker 是 Client：主动发
`initialize` / `session/new` / `session/prompt`，只接一个强制回调 `session/request_permission`，再读
`$acp/session/<sid>` 的 turn 投影与 `$acp/permission` 的审计。

- **驱动**：`acp_evidence:run/0`，依次跑 5 个场景，退出码 0。数据目录默认在 tmpfs
  （`/tmp/opencode/s9f-evidence/data-acp`，配 `require_durable_fs => false`）——**只用于证据，不代表
  交付配置的持久化性能**；要换持久化目录设 `S9F_ACP_DATA`。
- **帧级证据**：`acp/acp_sdk_agent_tee.py` 是裸 agent 的旁路 tee（SDK 用 `connect_read_pipe(sys.stdin)`
  读 fd 0，Python 层 stdin 包装会被绕过，所以在 fd 0 前接 OS 管道、线程原样落盘），因此
  `acp/client_to_agent.jsonl`（7 帧）是**逐字节的 client→agent 原文**，不含 agent 侧日志。
- **结果**（`acp/sdk_acp.out` 原文）：

```
== HANDSHAKE ==          state=ready   session_id=<<"acp-sdk-session-99a137fd">>
== plain ==              agent_message_chunk×1 + turn stopReason=end_turn
== permission(allow, kind=execute) ==  agent_message_chunk×1 + turn stopReason=end_turn
== permission(allow) ==  $acp/permission: decision=selected, reason="matched allowlist", toolCall.kind=execute
== permission(deny, kind=edit) ==      turn stopReason=refusal, updates=[]
== permission(deny) ==  $acp/permission: decision=cancelled, reason="not in allowlist", toolCall.kind=edit
== FINAL ==              state=gone   stop=<<"refusal">>
```

- **client→agent 帧**（`acp/client_to_agent.jsonl`）：`initialize` → `session/new`（带 `cwd` +
  `mcpServers=[]`）→ 3×`session/prompt` → `session/request_permission`(allow) 回包 id=0 →
  `session/request_permission`(deny) 回包 id=1。**两个回包都是规范嵌套结构**：

```json
{"id": 0, "jsonrpc": "2.0",
 "result": {"_meta": {"unified-mq": {"decision": "allow", "toolCall": {"kind": "execute", ...}}},
            "outcome": {"optionId": "allow-once", "outcome": "selected"},
            "reason": "matched allowlist"}}
{"id": 1, "jsonrpc": "2.0",
 "result": {"_meta": {"unified-mq": {"decision": "deny", "reason": "not in allowlist", "toolCall": {"kind": "edit", ...}}},
            "outcome": {"outcome": "cancelled"},
            "reason": "not in allowlist"}}
```

授权带 `optionId`（SDK 给的 `allow-once`），拒绝**不带** `optionId`——与 ACP v1 `AllowedOutcome` /
`DeniedOutcome` 的形状一一对应。

#### 4.18.8.1 落地偏差：官方 SDK 暴露的 `outcome` 扁平缺陷（已修）

ADR-026 §D5 冻结文本**未改**；本节是「落地后修正」批注。S9-F 第一次用官方 SDK 跑证据时，Agent 侧
以 `model_validate` 校验回包，直接失败：

```
ACP session/prompt failed: #{<<"code">> => -32602, <<"data">> => #{<<"errors">> =>
  [#{<<"input">> => <<"selected">>, <<"loc">> => [<<"outcome">>],
     <<"msg">> => <<"Input should be a valid dictionary or object to extract fields from">>,
     <<"type">> => <<"model_attributes_type">>]}, <<"message">> => <<"Invalid params">>}
```

原因：ACP v1 `RequestPermissionResponse.result.outcome` 是**判别联合**
`DeniedOutcome | AllowedOutcome`（判别键 `outcome`），即一个**对象**：

- `AllowedOutcome = {outcome: "selected", optionId: <str>, _meta?: ...}`
- `DeniedOutcome  = {outcome: "cancelled"}`（**无** `optionId`）

而 Broker 原来按内部 decision 的扁平形状发 `{"outcome": "selected", "optionId": "..."}`——`outcome`
是裸字符串，任何合规 Agent 都会以 `model_attributes_type` 拒绝。这是**只有真实 SDK 客户端能暴露**的
规范偏差（此前 `curl` + 假 agent 都按 Broker 自己的形状回包，自证循环）。

**修复**（语义零变化，只改 wire 投影）：

1. 新增 `acp_policy:wire/1`（并 export）与私有 `wire_meta/2`：把内部扁平 decision 转成规范嵌套
   result 对象；`selected` 带 `optionId`（缺省 `null`），`cancelled` 不带；`reason` 与 `_meta`
   （`_meta.unified-mq` 审计块）作为扩展成员随路——`_meta` 是 ACP 保留给实现自定义元数据的位置，
   合规对端忽略未知成员（SDK 实测 `model_validate` 通过、`field_meta` 保留）。
2. `acp_agent` 写 `session/request_permission` 回包处改调 `acp_policy:wire(Decision)`；**内部
   decision 形状不变**（`decide/2` 的返回值、`audit_body/4`、`$acp/permission` 的投影、以及全部
   依赖扁平 `outcome` 键的断言都保持原样）。
3. 测试：`acp_policy_SUITE` 新增 `wire_result_is_nested`（列入 `policy` group），断言嵌套形状、
   `_meta`/`reason` 随路、拒绝不带 `optionId`；`acp_agent_SUITE` 两处断言从扁平改为嵌套
   （`allowlisted_tool_is_granted` / `non_allowlisted_tool_is_denied`）。
4. **回归**：`rebar3 ct` **1063/1063、68 套件**（基线 1062 + 新增 1），`acp_policy_SUITE` 17 例、
   `acp_agent_SUITE` 17 例；`rebar3 dialyzer` **0 warning**。
5. 修复后重跑官方 SDK 证据：三个场景（plain / permission-allow / permission-deny）全通，帧原文即
   上面 §4.18.8 的两段回包。

**为什么这不算放宽 ADR-026**：ADR-026 §D5 冻结的是「`session/request_permission` 是唯一实现的 Client
回调 + 默认拒绝 + allowlist + 审计」这些**语义**；嵌套 `outcome` 是 ACP v1 对同一语义的**wire 编码**。
原实现编码错了，修正后语义一字未变——§4.18.4 的裁决顺序、§4.18.2 的三个目的地、§4.18.6 的限制全部照旧。


---

## 4.19 S9-F 追加（2026-11-12）：官方 A2A SDK 真实客户端证据

**是什么**：`test/protocol-compatibility/s9f/a2a/a2a_sdk_client.py`，用上游官方 Python SDK
`a2a-sdk 1.3.0`（**protobuf** API，`a2a.types` / `a2a.client.ClientFactory`）当**真实第三方 A2A
客户端**，跑证据节点 `127.0.0.1:18094`（`task_auto_complete => true`、tenant `t2` 的
`evidence-agent` 卡片）。原文输出：
[`test/protocol-compatibility/s9f/a2a/sdk_a2a.out`](../test/protocol-compatibility/s9f/a2a/sdk_a2a.out)。

| SDK 步骤 | 调用 | 官方 SDK 观测 | 落到本实现的哪一条 |
|---|---|---|---|
| 1 解析卡片 | `A2ACardResolver.get_agent_card()` | `name=unified-mq-evidence-agent`、`version=1.0.0`、`capabilities={streaming:false, push_notifications:false}`、`supported_interfaces=[{url, protocol_binding:JSONRPC}]`、`skills=[echo]` | §4.15.3 Agent Card 发现面（`/​.well-known/agent-card.json`，按 tenant 隔离） |
| 2 建连 | `ClientFactory(ClientConfig(streaming=false, supported_protocol_bindings=["JSONRPC"], accepted_output_modes=["text"])).create_from_url(BASE)` | 非流式 `BaseClient` | §4.14 `A2A-Version` 协商 + JSON-RPC 绑定 |
| 3 发任务 | `client.send_message(SendMessageRequest(message=Message(role=ROLE_USER, parts=[Part(text)])))` | `send_message` 返回 `AsyncIterator[StreamResponse]`，取到 `task.status.state=TASK_STATE_COMPLETED`、`history` 2 条（USER + AGENT） | §4.14 `SendMessage` + §4.15 的 `task_auto_complete` 内建执行器（SUBMITTED→WORKING→COMPLETED） |
| 4 二次发任务 | 同上 | 新 `task_id`，状态 `TASK_STATE_COMPLETED` | Task 状态机可重复创建 |
| 5 读回 | `client.get_task(GetTaskRequest(id=task_id))` | 直接返回 `Task`（**非** iterator）：`TASK_STATE_COMPLETED`、`history` 2 条 | §4.15 `GetTask`（按 id 读回事件溯源结果） |
| 6 列举 | `client.list_tasks(ListTasksRequest(page_size=10))` | 直接返回响应：N 个任务**全部** `TASK_STATE_COMPLETED` | §4.15 `ListTasks`（分页 + 状态过滤面） |

**如实记录两点**：

- SDK 1.3.0 是 protobuf 客户端：`Message(message_id, role, parts=[Part(text)])`、
  `SendMessageRequest(message=...)`、`GetTaskRequest(id=...)`（是 `id`，**不是** `name`）、
  `ListTasksRequest(page_size=...)`。`send_message` 是 `AsyncIterator[StreamResponse]`，而
  `get_task` / `list_tasks` 是**直接返回**——这是 SDK 的 API 形状差异，不是 Broker 的差异；
  Broker 侧三种都是同一 JSON-RPC 请求的同步响应。
- 本证据里 `task_auto_complete=true`，Broker 自己跑完生命周期；**没有**外部 agent 执行器，
  因此不测量「真实 agent 推理」。`task_auto_complete=false` 时 Task 停在 `SUBMITTED`，需外部执行器
  调 `a2a_task_registry:apply_event/4`（见 §4.15.7）。

---

## 4.20 S10-A 追加（2026-11-13）：WebRTC 信令前端（`broker_proto_webrtc`，只有连接层）

**是什么**：`apps/broker_proto_webrtc/`，WSS 信令接入前端的**首个代码交付**。它复用
`broker_ws` 的 `ws_handshake` / `ws_frame`（不写第二份 RFC 6455），每连接一个 `webrtc_conn`
gen_server，**不碰消息内核**（ADR-028：不产生 `#broker_message{}`、不调 `broker_queue` /
`broker_router`、无 cursor/retention）。

**证据**：CT `webrtc_conn_SUITE` 27 例（握手 4 / 认证 8 / 帧 10 / 超时 4 / TLS 1，全部
`port => 0`、真实 socket + 字节级客户端）、`webrtc_boundary_SUITE` 6 例（ADR-028 §D7 源码级守卫
+ 依赖账本）、`webrtc_validate_SUITE` 12 例（启动门控）。**没有真实第三方客户端证据**（零端口、无 `to` 转发，1:1 信令走不通）；**该缺口已于 S10-D D.1 交付**（`test/protocol-compatibility/s10/` 的 aiortc 1.13.0 两 peer 1:1 通话 + STUN/TURN 证据，§4.23.4，非浏览器）。

### 4.20.1 握手与子协议

| 项 | 行为 |
|---|---|
| 升级 | `ws_handshake:accept/2`，返回 `{ok, Response, Subprotocol}`（三元素） |
| 子协议 | `webrtc.v1` 必须在 `subprotocols` 白名单里；缺失或未知 → **HTTP 400 不升级** |
| 服务端优先 | 客户端把 `webrtc.v1` 排在第二位时，服务端仍选中它 |
| path | 必须是 `GET /websocket/<room>`（两段，S10-B 起强制）；其它形状 → **HTTP 400 不升级**。S10-A 曾接受任意 path |
| 传输 | `ranch_tcp` 与 `ranch_ssl` **共用同一个连接模块**；wss 走 `broker_security.tls` 的证书 |
| Upgrade 前请求头 | TCP/TLS 握手完成且 `set_active` 成功后启动一次 `handshake_read_timeout_ms`（默认 5000 ms）总窗口；部分字节不续期，完整 `\r\n\r\n` 撤销。超时直接关底层 socket，无 HTTP 错误或 WebSocket close 帧，连接进程正常退出以释放 Ranch 槽 |

### 4.20.2 认证（R-C1 / R-S7）

窗口在**握手完成的那一刻**开始计算（不是收到第一帧时），默认 `auth_timeout_ms = 5000`。

| 客户端发出 | 服务端响应 |
|---|---|
| `{"event":"authenticate","data":{"username":U,"password":P}}`（正确） | `{"event":"authenticated","data":{"peer_id":Id}}`，`Id` 为 16 字符 base64 |
| 同上但口令错 / 用户不存在 | `{"event":"unauthorized"}`，**连接保持**，可以重试 |
| 缺 `username` 或 `password` 字段 | `{"event":"unauthorized"}` |
| 窗口内发任何别的文本帧（含非 JSON） | `{"event":"unauthorized"}` |
| 窗口内什么都不发 | **close 1008**（policy violation）后关 socket |
| `require_auth => false`（仅回环 bind） | 握手完成即**主动**推一条 `authenticated`，随后直接进 `active` |

**`peer_id` 由服务端铸造**（`base64:encode(crypto:strong_rand_bytes(10))`，16 字符），客户端
不能指定；它只对本次连接有效，重连即换新值。这是 R-S7 的落地形态。

**口令不进日志、不进指标**，只在 `webrtc_conn:try_authenticate/2` 的栈上出现；认证走
`broker_security:authenticate_conn({user_pass, U, P})`，与其余六协议同一张 `users` 表。

### 4.20.3 帧策略与保活（R-T3 / R-T4）

| 客户端发出 | 服务端行为 |
|---|---|
| 文本帧 `ping`（裸字符串，非 JSON） | 文本帧 `pong` |
| 原生 opcode 9（ping） | 原生 opcode 10（pong），回显 payload |
| 原生 opcode 10（pong） | 忽略 |
| 文本帧，JSON 里**没有** `to` | `{"event":"invalid_message"}` |
| 文本帧，JSON 里**有** `to` | `{"event":"invalid_message"}`——S10-A 没有房间注册表，诚实说不能路由，不静默丢弃 |
| binary 帧 | **close 1003**；配 `binary_frames => ignore` 时改为丢帧并保持连接（不写日志） |
| 单帧超过 `max_frame_bytes`（默认 262144） | **close 1009** |
| RSV 位非 0 / 非法控制帧 / 未知 opcode | **close 1002** |
| 客户端 close 帧 | **回显**同 code 的 close 帧后关（1005/1006/1015 与越界值统一回 1000，RFC 6455 §7.4.1） |
| 分片（`fin => false` 首片 / `opcode 0` 续帧） | **重组**：首帧 opcode 决定 text/binary，续帧累积到 FIN=1 再处理；无起始帧的续帧、开消息期间的新数据帧 → **close 1002**。S10-B 补齐，见 §4.21.4 |
| 已认证后闲置超过 `idle_timeout_ms`（默认 60000） | **close 1001**（`infinity` 可关） |

文本 `ping`/`pong` 与原生 9/10 **并存**，两条路径都有用例钉死（上游只有前者，浏览器只会用后者）。

### 4.20.4 启动门控（`broker_proto_webrtc_app:validate/0`）

启动即拒绝（不静默降级）的七类配置：

| 拒绝 | 触发条件 |
|---|---|
| `{insecure_listener, Port, Ip}` | `require_auth => false` 且任一 listener 绑非回环地址 |
| `{invalid_require_auth, V}` | `require_auth` 不是布尔值（典型误配：从 `broker_security` 抄来一个协议名**列表**） |
| `{invalid_subprotocols, empty \| V}` | 空列表或含非 binary 条目 |
| `{invalid_handshake_read_timeout_ms, V}` | 不是正整数（拒绝 0、负数、`infinity`、原子与浮点数） |
| `{invalid_auth_timeout_ms, V}` | ≤ 0 |
| `{invalid_idle_timeout_ms, V}` | ≤ 0 且不是 `infinity` |
| `{invalid_max_frame_bytes, V}` | ≤ 0 |

**`require_auth` 是本 app 自己的 env 键**（ADR-028 §D5，照 `broker_proto_a2a` /
`broker_proto_mcp`），**不是** `broker_security.require_auth`——后者是「必须认证的协议名列表」，
出厂 `[]`。初版读错对象，导致装配成功的出厂 release 一启动就 `{error,{invalid_require_auth,[]}}`；
已在落地时修正并加两条回归用例（`webrtc_validate_SUITE`）。

**后续修补（pre-Upgrade 读超时）**：S10-D D.3 留痕的握手阶段静置缺口已补。`webrtc_conn_SUITE` 的 `handshake_timeout` 组新增 7 例：静默 TCP、部分 Upgrade 头、逐字节慢发、完整 Upgrade 后存活、陈旧定时器消息、WSS 完成 TLS 后无 HTTP 字节、单槽 Ranch 回收；`webrtc_validate_SUITE` 覆盖非法配置。

### 4.20.5 本阶段明确没有的东西（历史留痕：S10-A 时点）

> **本小节描述的是 S10-A 交付时点的状态，已被 §4.21 取代。** 原文保留以对照偏差，当前事实见 §4.21。

没有房间、没有成员表、没有 `to` 转发、没有 `joined`/`left`、不调 `broker_security:authorize/2`。另有一处传输层缺口：**未做 WebSocket 分片重组**（`fin => false` 的首片被当作完整文本，`opcode 0` 续帧被忽略），所以分片发送的 `authenticate` 会被判 `unauthorized`——浏览器信令客户端默认不分片，S10-B 补。
因此**跨房间越权在本阶段不存在可被利用的路径**——不是「已修好」，而是「还没有这条路径」。
逐条留痕见 `docs/security.md` §12.2（11 条）。

---

## 4.21 S10-B 追加（2026-11-13）：房间、五类事件、`to` 直投、ACL

**是什么**：在同一 app 上补**信令内核**——房间注册表（`phash2` 分片 + protected ETS）、五类服务器事件、`to` 进程直投、房间隔离与 ACL、服务端 API，并补齐 S10-A 记的两处传输层缺口（分片重组、close 回显）。**仍然不碰消息内核**：不产生 `#broker_message{}`、不调 `broker_queue` / `broker_router`、无 cursor/retention（`webrtc_boundary_SUITE` 扩到 9 例，源码级守卫）。

**证据**：CT **61 例**（`webrtc_signal_SUITE` 13 / `webrtc_room_SUITE` 14 / `webrtc_route_SUITE` 14 / `webrtc_acl_SUITE` 13 + `webrtc_conn_SUITE` 27→31 + `webrtc_boundary_SUITE` 6→9，全部 `port => 0`）。全量 `rebar3 ct` **1169/1169、75 套件**。**仍无真实第三方客户端证据**（`aiortc` / 浏览器 `RTCPeerConnection` 推到 S10-D），也没有压测数字。

### 4.21.1 房间绑定与生命周期

| 项 | 行为 |
|---|---|
| 房间键 | URL 路径 `GET /websocket/<room>`，只接受两段；其它形状 → **HTTP 400 不升级**（R-T1） |
| 加入时机 | 认证成功（或 `require_auth => false` 的握手完成）后自动 `join`，无需客户端额外指令 |
| 成员表 | 每分片一张 `protected` ETS `webrtc_room_shard_<N>_members`，行 `{{Room, PeerId}, Pid, Username}`；`erlang:phash2(Room, N) + 1` 选分片（**从 1 起**） |
| `room_shards` | 未设 = `schedulers_online`；改动必须重启（分片进程不在热更新路径上） |
| 持久化 | **无**。无 Mnesia、无 boot replay；重启后空注册表是**正确状态**（ADR-028 §D4） |
| 清理 | `terminate/2` → `leave`；被 `kill` 时由分片 `monitor` 兜底（`left` 恰一次）；分片重启后 30 s `sweep` 清残留 |

### 4.21.2 五类服务器事件（设计 §2.3 冻结）

| 事件 | 何时发 | 载荷 | 发给谁 |
|---|---|---|---|
| `authenticated` | 认证成功（或关闭认证的握手完成） | `data: {peer_id}` | 请求者 |
| `unauthorized` | 认证失败 / 未认证就发别的帧 / join 被 ACL 拒 | **无 `data`** | 请求者 |
| `invalid_message` | 缺/空/未知/跨房间 `to`、缺 `event`、relay 被 ACL 拒、房间满、`peer_id` 冲突 | **无 `data`** | 请求者 |
| `joined` | 同房间有新成员加入 | `data: {username, peer_id}` | **加入前已有**成员（不含加入者） |
| `left` | 同房间有成员离开（含 `kill`） | `data: {username, peer_id}` | **剩余**成员（不含离开者） |

全部是 **text 帧**（opcode 1），`event` / `data` 之外没有额外字段。

### 4.21.3 `to` 转发与房间隔离（R-X4）

| 客户端发出 | 服务端行为 |
|---|---|
| `{"event":E,"to":P,"data":D}`，`P` 是同房间活着的成员 | 把**原报文**转发给 `P` 的连接，追加/覆盖 `from` = 发送者 `peer_id`，**保留 `to`**，`E`/`D` 不改写 |
| `to` 指向不存在的 `peer_id` | `{"event":"invalid_message"}`，连接保持 |
| `to` 指向**另一房间**的 `peer_id` | 同上，且响应与「不存在」**逐字节相同**（不做存在性预言机） |
| `to` 为空串 / 非字符串 | `{"event":"invalid_message"}` |
| 缺 `to` | `{"event":"invalid_message"}` |
| 缺 `event` | `{"event":"invalid_message"}` |
| 客户端自带的 `from` | 被服务端**覆盖**（R-S7：`from` 只能是服务端铸造的 `peer_id`） |

`event` 名对服务器**不透明**：`offer` / `answer` / `candidate` / 任何自定义名都原样透传（`webrtc_route_SUITE` 有 SDP 与 ICE candidate 的逐字节比对）。

### 4.21.4 传输层补口（S10-A 遗留）

| 项 | 行为 |
|---|---|
| 分片消息 | `fin = false` 的数据帧开一条消息（opcode 决定 text/binary），`opcode 0` 续帧累积，FIN=1 时整体处理 |
| 无起始帧的续帧 | **close 1002** |
| 开消息期间又来新数据帧 | **close 1002** |
| 重组超限 | 累计字节数超 `max_frame_bytes` → **close 1009** |
| 客户端 close 帧 | **回显**同 code；1005/1006/1015 与越界值 → 1000 |

### 4.21.5 ACL（ADR-028 §D5）

| 路径 | 主体 | 拒绝时 |
|---|---|---|
| join（认证后自动） | `#{action => signal, tenant_id => T, destination => <<"$webrtc/room/", Room/binary>>}` | `{"event":"unauthorized"}` + **close 1008**（且**不进注册表**，客户端拿不到用不了的 `peer_id`） |
| relay（`to` 转发） | 同上（同一房间 = 同一 `destination`） | `{"event":"invalid_message"}`，连接保持 |
| 服务端 API（`webrtc_server`） | 同上 | `{error, unauthorized}` |

- `destination` **只作 ACL pattern 的匹配主体**，不是路由目的地——它不进 `broker_router`，也不代表信令「有 destination」。
- `authorize/2` 只读 `action` / `tenant_id` / `destination` 三个键；`data` 属性、`event` 名、消息体里的 `tenant_id` 都**不能**放大权限（`webrtc_acl_SUITE` 的 `not_bypassable` 组）。
- `broker_security.credential_capable/0` **未改**；`authorize(undefined, _)` 返回 `allow`，所以 `require_auth => true` 由适配器自己兜住（ADR-028 §D5）。
- `require_auth => false` 的匿名身份是 `principal => <<"anonymous">>, tenant_id => undefined`（填默认租户会因不匹配把全部信令拒掉）。

### 4.21.6 服务端 API（`webrtc_server`）

| 函数 | 行为 |
|---|---|
| `peers(Room)` | 房间成员列表（`#{peer_id, username, pid}`） |
| `publish(Room, Event)` / `publish(Room, Event, Data)` | 向房间广播一条事件，返回写入条数 |
| `send(Room, PeerId, Event)` / `send(Room, PeerId, Event, Data)` | 定向发送；未知 peer → `{error, unknown_peer}`（**不抛 `badarg`**，修上游 F-2） |

### 4.21.7 已声明的限制 / 边界

- **首期 1:1**：`max_peers_per_room` 默认 2，超额 → `invalid_message` + close 1008。多人房间（成员快照、选路）是 P2。
- **ACL 不能拆 join / relay**：两者共用同一 `$webrtc/room/<room>` 主体，只能整房间允许/拒绝。
- **无速率限制 / 无每 peer 令牌桶 / 房间数无上限**（见 `docs/security.md` §12.2 第 7 条）。
- **无 ICE 面**（S10-B 时点）：STUN/TURN（3478/UDP、relay 段）属 S10-C —— **已于 2026-11-14 交付，见 §4.22**。
- ~~无真实第三方客户端证据 / 无容量数字~~：**已由 S10-D 交付**——D.1 给的 aiortc 1.13.0 证据见 §4.23.4（**非浏览器**），D.6 的容量报告见 [`benchmarks/2026-11-14-s10-capacity.md`](benchmarks/2026-11-14-s10-capacity.md)。

---

## 4.22 S10-C 追加（2026-11-14）：STUN / TURN（`broker_ice`，仅 UDP）

**是什么**：一个**独立 app** `broker_ice`，给 WebRTC 提供 STUN Binding 与 TURN over UDP。**与信令面互不依赖**：`broker_proto_webrtc` 不开它照样工作，反之亦然（ADR-029 §D1）。**手写编解码**——不引入 `stun` hex 包（它拖 `fast_tls` + `p1_utils`，而那只为首期不做的 5349），净新增运行时依赖保持 0。出厂 `enabled => false`，装配进 release 但**零 socket**。

**证据**：CT **76 例**（`stun_codec_SUITE` 22 / `turn_auth_SUITE` 16 / `stun_server_SUITE` 13 / `turn_allocation_SUITE` 25〔D.3 两例 + D.6 relay 多帧回归一例〕，全部真实 UDP socket 且 `port => 0`）。全量 `rebar3 ct` **1251/1251、79 套件**。**真实第三方客户端证据已由 S10-D D.1 交付**（aiortc 1.13.0，**非浏览器**：裸 UDP STUN Binding 手工解码、两 peer `connected` + DataChannel 往返 + 18 个 `typ srflx`、TURN Allocate 落在 `49500-49519` 且错凭据 0 候选；诚实边界见 §4.23.4）；**容量数字已由 D.6 落盘**（[`docs/benchmarks/2026-11-14-s10-capacity.md`](benchmarks/2026-11-14-s10-capacity.md)）。

### 4.22.1 STUN（RFC 8489）与编解码

| 项 | 行为 |
|---|---|
| 首部 | 20 字节：type（14 位 method + 2 位 class + 2 位 0）、length（**不含首部自身**）、magic cookie `0x2112A442`、12 字节 transaction id |
| 属性填充 | 每个属性按 4 字节对齐；解码跳过 padding |
| `XOR-MAPPED-ADDRESS` | 反射地址与 cookie/transaction **绑定**（换 `tid` 解不出原地址）；**只编 IPv4** |
| `MESSAGE-INTEGRITY` | HMAC-SHA-1，按 RFC 把 length 补到 integrity 属性末尾再算；篡改可检出；缺属性按未认证处理 |
| `FINGERPRINT` | `crc32(到该属性之前) bxor 0x5354554E`；**必须是最后一个属性**，后面还有字节则判失败 |
| `ERROR-CODE` | reason phrase 按 wire 的 4 字节对齐规则；`error_code(Class, Number)` |
| 未知属性 | comprehension-required（`< 0x8000`）且在已理解集合外 → **420 + `UNKNOWN-ATTRIBUTES`**；comprehension-optional 忽略 |
| 畸形报文 | 长度不匹配 / 未按字对齐 / 截断属性 / 坏 cookie → **静默丢弃**（不回错误，UDP 上回错误只会放大攻击面） |

STUN Binding **不做认证**：它就是浏览器在拿到任何凭据之前探测 reflexive 地址用的；泄露的只是报文本身已经携带的源地址。

### 4.22.2 TURN（RFC 5766，仅 UDP）

| 方法 | 行为 |
|---|---|
| `Allocate` | 认证 → 检查 `max_allocations`（486）→ 从 `relay_port_range` 环绕取端口（最多试 8 个候选，耗尽/绑定失败 → **508**）→ 回 `XOR-RELAYED-ADDRESS` + `LIFETIME` + `XOR-MAPPED-ADDRESS`，响应带 `MESSAGE-INTEGRITY` |
| `Refresh` | 续命；`Refresh(0)` 拆除 allocation 并把端口还回池子（回 `LIFETIME 0` 后正常停止）；无 allocation → **437** |
| `CreatePermission` | 以 **peer IP** 为键（UDP 下任何端口都覆盖），`PERMISSION_LIFETIME_S = 300`；超 `max_permissions_per_allocation` → **508** |
| `ChannelBind` | channel number 必须在 `0x4000`–`0x7FFF`，否则 **400**；**必须先有该 peer 的 permission**，否则 **403**；超 `max_channels_per_allocation` → **508** |
| `ChannelData` | `<<Channel:16, Len:16, Payload>>`；无 allocation / 无绑定 / 无 permission → 静默丢弃 |
| `Send`（indication） | 无 permission → 静默丢弃（indication 没有响应槽） |
| `Data` | peer → 客户端，无绑定时回落 Data indication |

### 4.22.3 认证与 nonce（长期凭据）

| 场景 | 响应 |
|---|---|
| 完全没有 `MESSAGE-INTEGRITY` | **401** + `REALM` + `NONCE`（**即使也没带 `USERNAME`**——这正是每个 TURN 会话的第一包） |
| 有 `MESSAGE-INTEGRITY` 但缺 `USERNAME`/`REALM`/`NONCE` | **400**（残缺请求，再挑战也拼不起来） |
| `REALM` 与配置不符 | **441** |
| nonce 过期 / 伪造 / 非法 | **438** |
| 用户未知 / 口令错 | **401**（两者**不可区分**，与 `authenticate_conn/1` 同姿态） |
| 认证通过但 ACL `deny` | **403** |
| 5-tuple 已被别人占用 | **437** |
| 同用户名但凭据不匹配该 allocation | **441** |
| `REQUESTED-TRANSPORT ≠ 17` | **442**（在质询**之前**判定，客户端不会白拿一次挑战） |
| 未注册 method | **400** |

- **key 派生**：`MD5(username ":" realm ":" password)`，经 `broker_security:long_term_key/2` 从**同一张 `users` 表**取口令（R-I3：TURN 与信令同账号，TURN 额外混入 realm）。口令与 key **不进日志**（`turn_auth_SUITE:no_password_or_key_reaches_the_log/1` 带 probe 断言）。
- **nonce 是无状态的**：`base64(<<Ts:64, HMAC-SHA256(Secret, Ts) 前 16 字节>>)`，1 h 有效、未来 60 s 容忍时钟漂移。服务端不为每个客户端存表；重启即失效全部 nonce——正确，因为 allocation 也一起没了。
- **错误响应回显请求的 method**（RFC 8489 §7.3.3）且**不带 `MESSAGE-INTEGRITY`**（客户端验证不了刚被拒的凭据的摘要）。所有响应尾部带 `FINGERPRINT`。

### 4.22.4 与信令面、与内核的边界

| 项 | 事实 |
|---|---|
| app 依赖 | `kernel, stdlib, sasl, crypto, broker_security, broker_metrics`；**不含** `ranch` / `broker_ws` / `broker_queue` / `broker_router` / `broker_proto_webrtc` |
| 消息内核 | **不产生 `#broker_message{}`**、不调 `broker_queue` / `broker_router`、无 cursor/retention |
| 指标 | `.app.src` 列了 `broker_metrics`，但**代码零调用**（ADR-016 冻结键集，ADR-029 §D1） |
| 持久化 | 无。allocation / permission / channel 全在进程内存；重启即全丢（客户端重新 `Allocate`） |
| ACL 主体 | `#{action => turn_allocate \| turn_refresh \| turn_permission \| turn_channel \| turn_send, destination => <<"$ice/turn">>}`，**不带 `tenant_id`**（TURN 报文里没有租户字段） |

### 4.22.5 已声明的限制 / 边界

- **只做 UDP**：TURN over TCP、5349/TLS、DTLS 全不做（ADR-029 §D2）；`REQUESTED-TRANSPORT ≠ 17` → 442。
- **链路无加密**：`MESSAGE-INTEGRITY` 提供完整性，不提供机密性；跨公网部署需自行评估（`docs/security.md` §12.3 第 2 条）。
- **无 IPv6**：`turn_ip` 非 IPv4 → 启动失败；XOR 地址族只编 IPv4。
- **不是 ICE agent**：只做 STUN/TURN 服务端，不做候选配对/连通性检查/选路（那在浏览器侧）。
- **单节点**：allocation 与 relay 端口都是节点内资源，无跨节点语义。
- **无速率限制**：只有全局 `max_allocations`（默认 1024）与每 allocation 的 permission/channel 上限。
- ~~无容量数字~~：**已由 S10-D D.6 交付**（[`benchmarks/2026-11-14-s10-capacity.md`](benchmarks/2026-11-14-s10-capacity.md)：allocation 顺序 p50 893 µs、并发 12/12、relay 突发 0.77 送达）。**aiortc 第三方证据**见 D.1 / §4.23.4（非浏览器）。

---

## 4.23 S10-D 追加（2026-11-14）：S10 能力 / 限制清单 + 与 ADR-028/029 一致性

S10-A/B/C 已在 §2 与 §4.20/§4.21/§4.22 逐条写清能力。D.5 要求把**整期 S10 的能力与限制收敛成一张总表**，并逐行核对与两个 S10 冻结 ADR 的一致性——本节即这张清单（对应设计稿 §3.9「每裁剪一项都要在能力矩阵里留一行」与 §3.10「S10-D 追加：S10 的能力与限制清单 + 与 ADR-028/029 的一致性」）。

### 4.23.1 能力清单（S10 交付）

| 能力 | 交付 | 冻结依据 | 证据 |
|---|---|---|---|
| WebRTC 信令接入（WSS，子协议 `webrtc.v1`） | ✅ | ADR-028 §D1 | CT 45+61 例（§4.20） |
| 房间绑定 `/websocket/<room>` + 注册表（分片 ETS，内存态） | ✅ | ADR-028 §D4 | `webrtc_room_SUITE` 14 例（§4.21） |
| 五类服务器事件（`authenticated`/`unauthorized`/`invalid_message`/`joined`/`left`） | ✅ | 设计 §2.3 冻结 | `webrtc_signal_SUITE` 13 例（§4.21.2） |
| `to` 进程直投 + 房间隔离（不做存在性预言机） | ✅ | ADR-028 §D2/D3 | `webrtc_route_SUITE` 18 例（§4.21.3） |
| per-room ACL（join + relay 共用主体） | ✅ | ADR-028 §D5 | `webrtc_acl_SUITE` 13 例（§4.21.5） |
| 信令认证接统一身份表（`authenticate_conn/1`） | ✅ | R-X1 | `webrtc_conn_SUITE` 34 例（§4.20.2） |
| STUN Binding（RFC 8489，无认证） | ✅ | ADR-029 §D1 | `stun_codec`/`stun_server` 34 例（§4.22.1） |
| TURN over UDP（RFC 5766 全套） | ✅ | ADR-029 §D2 | `turn_allocation_SUITE` 25 例（§4.22.2） |
| 长期凭据接同一张 `users` 表（`long_term_key/2`） | ✅ | ADR-029 §D3 | `turn_auth_SUITE` 16 例（§4.22.3） |
| **真实第三方客户端证据**（aiortc，非浏览器） | ✅ | R-E3 / D.1 | `test/protocol-compatibility/s10/`（§4.23.4） |
| **不落盘运行时证明** | ✅ | ADR-007 游标语义 | `run_no_persist.sh`（§4.23.4） |
| **安全专项**（行为探测 + 8 冻结用例 + 缺口留痕） | ✅ | R-X2/R-X4 | D.3（§4.23.2） |
| **可观测**（结构化脱敏日志，冻结键集不扩容） | ✅ | R-O2 / R-X6 | D.4（§4.23.3） |

### 4.23.2 D.3 安全专项的探测结论（逐条钉死）

S10-D D.3 对信令面与 ICE 面做了一轮「先探测真实行为、再冻结用例」的安全专项；**在该阶段时点，除下述握手读超时缺口外，实现侧未发现需修补的缺陷**，全部如实留痕（含良性行为与不可达边界）：

- **信令面**（`webrtc_route_SUITE` +3 / `webrtc_conn_SUITE` +3）：`to` 为非二进制 → `invalid_message`（类型混淆穿不过寻址层）；单连接连拒 50 条后合法信令仍路由（持续滥用退化探针，证明拒绝是纯状态转移）；self-loop 回环投递一次（良性，无循环无放大）；深嵌套 JSON 数组 → `invalid_message`（`json:decode` 不栈溢出，**无 JSON 深度专项防御也不需要**）；非法 UTF-8 → `invalid_json` → `invalid_message`；超大 `to` 撑爆帧 → 1009。
- **ICE 面**（`turn_allocation_SUITE` +2）：channel number 闭区间 `0x4000-0x7FFF` 两边界值钉成 `{ok}`（各用独立 peer，一 peer 只绑一 channel）；畸形 LIFETIME（非 4 字节）→ 400 且 allocation 存活。
- **一处真实缺口（S10-D 时点如实留痕，后续已补）**：`webrtc_conn` 握手阶段曾无读超时（`auth_timeout_ms` 只在 101 后生效）。现由 `handshake_read_timeout_ms` 在 TCP/TLS 握手与 `set_active` 成功后启动一次总窗口，部分字节不续期，完整请求头立即撤销；超时无 WebSocket close 帧地直接关 socket 并正常退出，释放 Ranch 槽。对应 CT 见 §4.20.4 的后续修补说明。
- **三处不可达、不设用例（如实留痕）**：超大单 UDP 报文（单数据报 ≤ ~65507 字节，UDP 协议边界）；permission 过期重放（`PERMISSION_LIFETIME_S=300 s`，CT 等 5 分钟不现实）；负数/非整数 Refresh lifetime（`stun_codec:lifetime/1` 解 32 位无符号，wire 不可达）。

### 4.23.3 D.4 可观测的口径（与 ADR 一致性）

- **日志**：`webrtc_conn` 发结构化 `?LOG_INFO`（`authenticated`/`auth_refused`/`relay`/`signal_refused`/`disconnect`），`turn_allocation` 发 `allocated`/`released`——带 `room`/`peer_id`/`username`/`bytes`/client 5-tuple/relay_port，**永不记 `data`、口令、key、SDP/candidate**（`docs/security.md` §9 日志最小化、R-X6）。`webrtc_route_SUITE:the_log_carries_room_peer_and_bytes_but_never_the_payload` 用 logger handler 捕获断言 payload/口令缺席；`turn_auth_SUITE:no_password_or_key_reaches_the_log` 覆盖 ICE 侧。
- **`broker_metrics` 冻结键集不扩容**：ADR-016 §16.2 是冻结文本，S10-D 不为信令/ICE 的失败路径加键（沿用 `docs/security.md` §12.1 第 17 条口径）。连接数复用既有 `connections_current`；房间数/信令速率/ICE 分配数/relay 字节数**暂不单独出指标**（避免高基数与语义错配），运维按日志特征盯。
- **traceparent**：由 `broker_ws` 在握手门口按 opt-in（默认 off）接收并进消息头（W3C 上下文随消息走），连接日志不重复发射——与 S7 `broker_event_trace` 门控一致。
- **与 ADR-028 一致**：信令面不产生 `#broker_message{}`、不碰 `broker_queue`/`broker_router`、无 cursor/retention、房间是连接态内存（重启清空）。**与 ADR-029 一致**：ICE 面独立 app、出厂零 socket、只 UDP、单节点。

### 4.23.4 真实第三方客户端证据（D.1）

第三方实现是 **aiortc 1.13.0，不是浏览器**（环境无 headless Chromium，已在 `test/protocol-compatibility/s10/README` 标注）：

- 裸 STUN Binding（无库，逐字节 hex + 手工解码 XOR-MAPPED-ADDRESS）；
- 两 aiortc peer 走 `iceTransportPolicy`（经底层 `aioice` 私有属性设 `RELAY`）→ `connected` + DataChannel 载荷往返一致 + 18 个 `typ srflx` 由我们的 STUN 签发；
- aiortc TURN：`force_relay_policy` → 正确凭据落在 relay 端口段、错误凭据 0 候选（aioice 从不发 `CreatePermission`，故 relay-to-relay 媒体由 CT 侧 `ice_test_client` 证明，见 §4.22.2）。

跑法：`test/protocol-compatibility/s10/run_evidence.sh`（aiortc 在 `/tmp/opencode/s10-libs`，`PYTHONPATH` 注入）。**逐项限制清单**在 §4.20.5/§4.21.7/§4.22.5 各小节已列；本 §4.23 收敛为 §2 能力矩阵的两行限制列。

### 4.23.5 非目标与裁剪项逐行留痕（D.8）

设计稿 §3.9 要求「每裁剪一项都要在能力矩阵里留一行」，与 S8 对 MQTT-SN / QUIC / WS 的处理一致（§4.11–§4.13）。**S10-D D.8** 把 §1.3 非目标表（9 项）与 R-I6 裁剪项逐条钉在此：**每一条都在能力矩阵有对应行，明确「首期不做」而非「已完成」**。R-I6 点名的 5 项（5349/TLS、TURN over TCP、ICE-lite、Trickle ICE、IPv6）已并入下表的 ICE 面行。

| # | 裁剪项（首期不做 / 不实现） | 来源 | 首期口径 / 落点 |
|---|---|---|---|
| 1 | 音视频媒体处理（SFU / MCU / 转码 / 录制 / 混流） | §1.3 非目标 | 媒体 P2P 或经 TURN 中继，Broker 不碰 RTP/RTCP；S10 只做信令 + ICE 辅助。无 SFU/MCU 代码路径 |
| 2 | SCTP DataChannel 的 Broker 内终结 | §1.3 非目标 | DataChannel 是 P2P；仅 SDP 的 `m=application` 段作为文本被透传，Broker 不终结 SCTP |
| 3 | SDP / ICE candidate 当业务消息持久化、进队列、建 SubRef cursor | §1.3 非目标 + OQ-2（ADR-028 §D1/D2 冻结） | 信令瞬时、过期即无意义；`webrtc_boundary_SUITE` 断言无 `#broker_message{}`/`broker_queue:`/`.cursors`；D.2 运行时实测三不变（§4.23.4 同源） |
| 4 | 完整实现 W3C WebRTC 规范 / 浏览器兼容性承诺 | §1.3 非目标 | 只提供信令 + ICE；浏览器行为由第三方证据验证（**诚实口径：证据是 aiortc 不是浏览器**，§4.23.4），不承诺 W3C 逐字兼容 |
| 5 | TURN over TCP / DTLS 完整矩阵 | §1.3 + R-I6 | 只做 UDP（`REQUESTED-TRANSPORT ≠ 17` → 442）；TURN over TCP / DTLS 不实现 |
| 6 | TURN-over-TLS `5349` 全套认证模式 | §1.3 + R-I6 | 5349 不监听、无 TLS-terminating TURN；`broker_security_tls` 证书仅复用于 WSS 信令面，不用于 TURN |
| 7 | ICE-lite | §1.3 + R-I6 | 本 app 是 STUN/TURN **服务端**、不是 ICE agent，不做 ICE-lite 候选配对/连通性检查（那在客户端侧） |
| 8 | Trickle ICE 全套优化 | §1.3 + R-I6 | 不做候选 trickle 批处理/节流优化；候选在 SDP 里整体交换，服务端逐条透传 |
| 9 | IPv6 候选 | §1.3 + R-I6 | `turn_ip` 非 IPv4 → 启动失败；STUN/TURN 与 relay 端口只编 IPv4，无 IPv6 监听 |
| 10 | 多路房间 / 大型会议（>2 人）规模化选路 | §1.3 非目标 + §2.7 | 首期对齐 1:1（`max_peers_per_room` 默认 2，超额 close 1008）；多人房间/选路为 P2 |
| 11 | 各协议官方 CloudEvents Binding 逐字实现 | §1.3 非目标 + S7 已结案（roadmap §9.1） | S7 已定「不立项」；S10 沿用统一 `ce-*` 项目定义，不做逐字 Binding |
| 12 | 引入 Cowboy 作为全站 HTTP 框架、替换 ranch | §1.3 非目标 + OQ-3 | 信令面复用 `broker_ws`（ranch），不引入 Cowboy；`syn`/`stun` 亦不需要（D.1 已证 stun hex 包与首期范围冲突） |
| 13 | OTel 导出层、审计日志外部 KMS 托管/轮换 | §1.3 非目标 + `docs/security.md` §12 既有待办 | 审计哈希链 + Ed25519 签名已于 2026-11-25 实现（`security.md` §11.2，S10 之后）；本条仅剩 OTel 导出层与外部 KMS；S10 不扩面 |

上表 13 行覆盖 §1.3 全部 9 项非目标（第 5–9 行是 R-I6 点名的 5 项，其中 TURN over TCP/DTLS 与 5349/TLS 拆开以对应 R-I6 的逐字列举）。**§2 能力矩阵两行（WebRTC / STUN-TURN）的「已知限制」列均引用 §4.23**，其下即本 §4.23.5 逐行清单——与 S8 对 MQTT-SN / QUIC / WS 的处理（§4.11–§4.13）同构。

---

## 4.24 S11-A/B/C/D 追加：CoAP（`broker_proto_coap`，RFC 7252 over UDP + RFC 7641 Observe + DTLS〔PSK 或证书/mTLS〕）

**是什么**：一个**独立 app** `broker_proto_coap`，把 CoAP（RFC 7252）的请求/响应面接进消息内核：UDP 前端 + 自写报文编解码 + 资源路由 + `/.well-known/core`。出厂 `enabled => false`，装配进 release 但**零 socket**、零 listener 子进程（ADR-031 §D6）。**不 vendor 上游 `gen_coap`**：OQ-3 的构建 spike 实测它在 OTP 28.3.1 上编译通过但运行时核心不可用（`http_uri` / `pg2` 已移除），因此自写 `coap_codec`，**净新增运行时依赖 0**（ADR-031 §D1）。**发现面也过 ACL（2026-11-27）**：`/.well-known/core` 的 link-format 文档列出的动态 retained 目的地现在逐项过 `broker_security:authorize(principal, subscribe, destination)`（与逐目的地 `GET` 同一判定），策略列表/`deny` 姿态下不再泄露被拒目的地；静态 `resources` 是运维声明的配置、非租户数据，不过滤。

**边界一句话**：CoAP 的 CON/ACK 是**datagram 级**确认（重传窗口内不重复执行），不是 MQTT QoS 1 的端到端可靠投递（ADR-031 §D3）；资源路径**就是** `broker_router` 的 destination，没有第二套命名空间（§D4）。

**证据**：CT **73 例** = `coap_codec_SUITE` 48（纯函数：字节 ↔ 报文）+ `coap_resource_SUITE` 13（方法映射，真实 retain/queue/event 内核）+ `coap_listener_SUITE` 7（真实 UDP socket，`port => 0`，对手方是「用 `coap_codec` 编解码的裸 UDP 客户端」）+ `coap_app_SUITE` 5（app 启动姿态：disabled 零 children / enabled 一个 listener + 端口 / `coap`、`coaps` 的 `require_auth` 拒绝 / 负控）。全量 `rebar3 ct` **1324/1324、83 套件**（S10-D 基线 1251/1251、79 套件 + 本 app 73 例/4 套件，零回归）。`rebar3 dialyzer` **0 warning**；`rebar3 xref` 302 条**全部是 unused-export**（与既有 285 条同类，没有 undefined/unreachable）。**真实第三方客户端（libcoap）证据尚未产出**，Gate S11 该项未勾选。

**S11-B 追加后的证据（当时快照，2026-11-15）**：CT **96 例** = `coap_codec_SUITE` 48 + `coap_resource_SUITE` 14（+1：`observe_1_returns_representation_without_option`——`Observe=1` 仍按常规 GET 返回表示且不带 Observe 选项）+ `coap_observe_SUITE` 10（新增，纯函数：关系表 / `next_seq_wraps_at_2pow24` 序列回绕 / `sweep_window_is_clamped` 窗口钳制 / `notify_message_carries_sequence_token_and_code` 报文形状）+ `coap_listener_SUITE` 19（+12：`observe_con_notifies_and_acks` 空 ACK 取消重传、`observe_con_retries_then_gives_up` 缺 ACK 重传与放弃、`observe_non_is_at_most_once`、`observe_deregister_with_observe_1`、`observe_rst_deregisters`、`observe_stray_rst_does_not_crash`、`observe_rst_is_endpoint_scoped`、`observe_two_observers_same_dest_both_notified`、`observe_bounded_table_refuses`、`observe_max_age_expires_relationship`、`observe_plain_udp_principal_is_allowed`、`observe_ack_and_rst_are_not_requests`）+ `coap_app_SUITE` 5。全量 `rebar3 ct` **1347/1347、84 套件**（1324/1324、83 套件 + 本阶段 23 例 / 1 新套件；`broker_subscription_SUITE` 仍是 53/53）。`rebar3 dialyzer` **0 warning**；`rebar3 xref` **302** 条仍全部是 unused-export（本阶段**没有新增**告警）。`rebar3 release` 装配成功。**真实第三方客户端（libcoap）证据仍未产出**，Gate S11 该项仍未勾选。

**S11-C 追加后的证据（S11-C 时点快照，2026-11-16；数字已被后续阶段超越，见本节末尾「当前实测」）**：CT **113 例** = `coap_codec_SUITE` 48 + `coap_resource_SUITE` 14 + `coap_observe_SUITE` 10 + `coap_listener_SUITE` 20（+1：`block1_keyed_by_request_tag_across_changing_tokens`＝换 token、同 `Request-Tag` 必须重组）+ `coap_app_SUITE` 7（+2：`coaps_requires_dtls_listeners`〔`coaps` 进 `require_auth` 但存在明文 listener → 拒启〕、`dtls_without_users_is_refused`〔`coaps` listener 但 `users` 空 → 拒启〕）+ `coap_dtls_SUITE` 14（**新套件**，真实 PSK 客户端：`dtls_psk_write_and_read`、`unknown_identity_is_refused`、`dtls_con_dedup`、`identity_does_not_leak_between_handshakes`、`acl_denies_on_dtls`、`acl_allows_on_dtls`、`tenant_isolation_on_dtls`、`dtls_observe_registers_and_notifies`、`dtls_session_cap`、`dtls_per_principal_cap`、`dtls_abandoned_releases_slot`、`dtls_close_cleans_up`，另两例为握手/策略辅助）。全量 `rebar3 ct` **1373/1373、84 套件**（S11-B 基线 1347/1347、84 套件 + S11-C 25 例〔`coap_dtls_SUITE` 14 + `coap_app_SUITE` +2 + `broker_security_SUITE` +9〕+ libcoap 证据阶段 1 例，**零回归**；`broker_subscription_SUITE` 仍 53/53）。`rebar3 dialyzer` **0 warning**；`rebar3 xref` **302** 条全为 unused-export（本阶段**零新增**）。**容量已实测落盘**：[`docs/benchmarks/2026-11-16-s11c-dtls-capacity.md`](benchmarks/2026-11-16-s11c-dtls-capacity.md)（握手 41/s、RTT p50 347 µs、稳态约 4.4k req/s 零错误、DTLS ≈ 明文 1.8×）。**真实第三方客户端（libcoap）证据已补齐**：`test/protocol-compatibility/s11c/libcoap/` 用 libcoap v4.3.5 `coap-client` 跑 8 个用例全 PASS，并据此修复两条 Block1 实现缺陷（§4.24.9.1）。

**当前实测（2026-11-28，OTP 29.1.2）**：CoAP **七套 125 例全绿**——`coap_codec` 48 + `coap_resource` **16** + `coap_observe` 10 + `coap_listener` **22** + `coap_dtls` **17** + `coap_app` 7 + `coap_block2` 5。上面 S11-C 快照的 113 例之后新增 12 例：`coap_dtls` +3（S12-B 准入闸门 `dtls_node_cap_refuses_but_keeps_the_holder` / `a_released_node_slot_is_usable_again`，及连接计数 `connections_current_tracks_the_dtls_session_lifecycle`）、`coap_block2` +5（2026-11-20 服务端 Block2 分块）、`coap_resource` **+2**（2026-11-27 发现面 ACL 过滤：规则列表只列 `t1/#` 内的 retained 目的地、不列规则外的；`deny` 姿态下不列任何 retained 目的地）、`coap_listener` **+2**（`observe_give_up_of_one_keeps_the_other`：两个 CON 观察同一目的、其中一个耗尽重传预算放弃后另一个仍收到新通知——证伪「一关系拆除取消共享订阅/detach」；`observe_max_age_renews_on_notification`：3 s Max-Age 窗口内第二次通知刷新 `last_notified`、关系续活——证伪「窗口自注册起算」。两个变异各自只打红对应例，2026-11-28）。命令：`rebar3 ct --suite` 列出七个套件，结果 `All 125 tests passed`。

### 4.24.1 编解码（`coap_codec`）

| 项 | 行为 |
|---|---|
| 首部 | 4 字节：`ver(2)=1` + `type(2)` + `TKL(4)` + code(8) + Message ID(16)；TKL 0–8，9–15 是保留值 → `{error, reserved_token_length}` |
| code | `0.01` GET / `0.02` POST / `0.03` PUT / `0.04` DELETE / `0.00` empty / `x.yy` 响应；解码统一成 `{method, M}` 或 `{response, Class, Detail}` |
| option 编码 | delta/length 各 4 bit，13/14 两种扩展（14 → 后面 1/2 字节，值 = 扩展值 + 13 / 269）；**编码侧按 option number 升序**（delta 天然单调），重复 option 按写入顺序保序 |
| option 值 | 已知 uint 类 option（`observe` / `block1` / `block2` / `size1` …）解码成整数、**前导 0 字节丢弃**（0 编成空字节）；`uri_path` / `uri_query` 是二进制分段 |
| `block1`/`block2` | `block_value(Num, More, Size) -> {Num, More, Size}`（`Size` 是 16/32/…/1024 的字面值，内部编码为 SZX 0–6） |
| `uri_path` / `destination` | 所有 `uri_path` 分段按 `/` 连接成一个二进制；`a/b/c` → `<<"a/b/c">>` |
| CoRE Link Format | `link_format/1`：`</path>;rt="…";if="…"`，属性值是字符串或整数，特殊字节按 RFC 6690 百分号转义 |
| 拒绝的畸形 | 短于 4 字节、版本 ≠ 1、保留 TKL、空报文却带 payload marker、option nibble `0xF`、截断的 option、长度不匹配 → 全部 `{error, Reason}`（listener 静默丢弃） |
| 刻意不做 | 不拒绝 option number 0（delta 编码天然单调，加防御性检查是死代码）；不把「未按升序排列的重复 option」当错误——结构上不可能出现 |

### 4.24.2 资源映射（`coap_resource`）

| 方法 | 行为 | 成功码 |
|---|---|---|
| `GET /a/b` | 只读 retained 表示（`broker_retain:lookup/1`）；不读日志、不是「日志尾巴」 | `2.05 Content`（带 `content_format`，若写入时记过）+ 不存在 `4.04` |
| `PUT /a/b` | 发布 + retain（ADR-018 的 append → retain → dispatch 顺序）；空 payload = 删除 retained | `2.04 Changed` |
| `POST /a/b` | 发布，**不** retain（事件语义） | `2.01 Created` |
| `DELETE /a/b` | 删除 retained；**幂等**，目标不存在也回 `2.02` | `2.02 Deleted` |
| `GET /.well-known/core` | CoRE Link Format：静态 `resources` + 所有 retained destination | `2.05`（`content_format = 40`） |
| `GET /a/b` + `Observe=0` / `Observe=1` | 照常返回当前表示，另由 listener 注册 / 注销观察关系（§4.24.6）：`Observe=0` 的 2.05 带 `Observe:0`，`Observe=1` 的**不带** Observe 选项 | `2.05 Content` |
| 空 destination | 根路径不是合法发布目标 → `4.00` | — |
| 超过 `broker_limits:max_message_bytes/0` | 写路径先于任何工作拒绝 → `4.13` | — |
| ACL | `broker_security:authorize/2`：GET 用 `subscribe`、写用 `publish`；匿名（`principal => undefined`）在 `acl => allow` 下放行。**plain UDP 上 principal 恒 `undefined`，故 S11-B 的 ACL 实际无法拒绝一个 datagram**（接入鉴权待 S11-C DTLS）；S11-B 能产出的 `4.03` 只有容量路径（`max_observes` 满） | S11-C 接入鉴权前，`4.03` 仅来自容量 |

写入构造的是普通 `#broker_message{}`（`proto_meta` 记 `client => <<"coap">>`、`content_format`、`retain`、`method`），因此路由、事件策略、订阅投递、retain 全部复用既有层——**没有 CoAP 专属存储或投递分支**。

### 4.24.3 listener（`coap_listener`）

| 项 | 行为 |
|---|---|
| socket | 每个 listener spec 一个 UDP socket（`gen_udp:open`，`binary` + `{active, N}`（N=100）+ `reuseaddr`）；收满预算后 socket 转 passive，由 1 s 维护 tick 重 arm `{active, N}`（与 `mqtt_sn_listener` 同姿态，`{active, true}` 会让洪泛填满邮箱）；`port => 0` 时由内核分配，`coap_listener:port/1` 读回；绑定失败 = 启动失败（`{bind_failed, Port, Reason}`） |
| 配置 | app env 是默认值（`max_message_bytes` / `dedup_window_ms` / `max_dedup_entries` / `max_requests_per_second` / `max_endpoints` / `block_size` / `max_block1_bytes` / `resources` / `recbuf_bytes`，**S11-B 增 `max_observes`(4096) / `observe_ack_timeout_ms`(2000) / `observe_max_retrans`(3) / `observe_max_age_s`(30)**），listener spec 可逐项覆盖 |
| CON | 回 piggybacked ACK，**回显请求的 type/Message ID/token**（RFC 7252 §5.2.1） |
| CON 去重 | `{IP, Port, Message ID}` → 缓存**原始回复字节**；窗口（`dedup_window_ms`，默认 247 s = EXCHANGE_LIFETIME）内重复 CON 直接重发缓存、**不重复执行**（§4.8.2） |
| NON | 不回 piggybacked ACK；资源的回答作为独立 NON 响应发出（at-most-once，§D3） |
| Block1 | 按 `{IP, Port, tag, destination}` 重组：`tag` 优先取 `Request-Tag`（RFC 9175 §3.1，option 292），缺省才退回 `token`（RFC 7959 §2.1）——**libcoap v4.3.5 每块换 token、但 `Request-Tag` 不变**，只按 token 建键会让分块永远归不到一条流（§4.24.9）；`M=1` → `2.31 Continue` 回**收到的块号**（RFC 7959 §3.2 Figure 7：请求 `1:0/1/128` 应答 `1:0/1/128`，不是 `1:1/1/128`）；最后一块拼好后交给资源层；超过 `max_block1_bytes` → `4.13`；中间块找不到流 → `4.08` |
| 限流 | 每端点令牌桶（`max_requests_per_second`，按秒回填），**在解码前**扣减；端点表超过 `max_endpoints` 时拒绝新来源（不驱逐已有桶） |
| 超长 | 原始 datagram 超过 `max_message_bytes` → 解码前丢弃 |
| 畸形 | `coap_codec:decode/1` 返回 `{error, _}` → 静默丢弃、不崩、不影响后续 datagram |
| 有界状态 | 三张表（dedup / endpoints / block1）都在 1 s tick 上按 `dedup_window_ms` 清理；dedup 另受 `max_dedup_entries` 上限约束（超限丢三分之一）。**S11-B 再加两张**（`observes` / `pending`，见 §4.24.6）：`observes` 在 1 s tick 上按 `Max-Age` 清扫；`pending` **不按 tick 清扫**，由 NSTART=1 与每条通知的重传 timer 在 ≤ 关系数内自收（ACK/RST/替换/重传耗尽即出表） |
| 指标 | 只 inc 既有键：`bytes_in`（收到即计）、`frame_decode_errors`（超长或解码失败）、`protocol_errors`（限流拒绝）——**不扩冻结键集**（ADR-016） |

### 4.24.4 已声明的限制 / 边界

- ~~无 DTLS~~：**已由 S11-C 交付**（§4.24.8）。明文 UDP listener 上 `principal` 仍恒 `undefined`、ACL 只在 `acl => allow` 下有意义；要身份与 ACL 生效必须用 `transport => dtls` 的 listener（`coaps`）。**DTLS 本身仍无**：OSCORE、会话票据与会话恢复、一个 listener 多 realm（证书 / mTLS **已由 S11-D 交付**，见 §4.24.10）。
- ~~**Observe 没有跨节点 / 崩溃恢复**（S11-B）~~：~~观察关系表 `observes` 与未确认通知表 `pending` 都在 `coap_listener` 进程内存里，listener 重启即空；对端**不会**收到错误，只会在 `Max-Age` 内收不到通知，需自己重新 `Observe=0`。跨节点（多节点部署下客户端被负载均衡到另一节点）同理。~~ **2026-12-02 S11-F 已交付**（§4.24.12）：这曾是 S11-B 的真实上限，现已由 durable registry + ra 复制 + 启动重 attach 关闭；`pending` 仍不持久（跨故障间隙 at-most-once，见 §4.24.12）。
- **通知不是 QoS 1**（S11-B，ADR-031 §D3）：CON 通知只有 **datagram 级**重传（`ACK_TIMEOUT` × `MAX_RETX`，默认 2000 ms × 3），NON 通知**至多一次**。不落盘、不在内核重投、不跨重启、不提供「恰好一次」。要业务级可靠投递请走 MQTT QoS 1/2 前端或内核 cursor 重放，不要指望 Observe 通知。
- **Block2 服务端分块（2026-11-20 落地）**：服务端**支持 Block2 分块响应**（RFC 7959 §3）——GET 带 `block2:{Num,_,ReqSize}` 时按客户端请求的块大小切片回送，末块 `More=false`，不带该选项则整条一个数据报（**零回归**，非分块客户端无感知）。块大小完全由客户端 `ReqSize` 决定，故 >1.1 KB 的 retained 表示现在**能写也能分块读回**。仍**不做**的是：跨块响应缓存/重传（每块是当前 retained 状态的自包含投影，无 per-transfer 表）、**Observe 通知的分块推送**（`coap_observe:notify_message/4` 仍单数据报，>1.1 KB 的通知受单报文约束；后续通知的块大小由客户端另发 GET+block2 协商）。见 `docs/superpowers/specs/2026-11-20-coap-server-block2-design.md`。
- **Block-wise 的实测口径**（ADR-031 §D7 的答复）：Block1 已与 **libcoap v4.3.5 互通**，且按 RFC 7959 修正了 `2.31` 的块号语义、按 RFC 9175 用 `Request-Tag` 建流（§4.24.9），**不再是 draft-18 的旧语义**。~~Block2 **未实现**，是上面那条真实上限。~~ **2026-11-20 已交付服务端 Block2 分块响应**（见上一条），原来的「约 1 KB 响应上限」对带 `block2` 选项的 GET 不再成立；Block1 证据在 `test/protocol-compatibility/s11c/libcoap/`，Block2 证据在 `apps/broker_proto_coap/test/coap_block2_SUITE.erl`（5 例，真实 UDP）。
- **无 multicast、无 CoAP over TCP/WebSocket**（RFC 8323 非目标）、无 OSCORE、无 `If-Match`/`ETag` 条件请求、无 CoAP 专属的服务发现资源（只有 `/.well-known/core`）。
- **真实第三方客户端证据已落盘（S11-C）**：`test/protocol-compatibility/s11c/libcoap/` 用 **libcoap v4.3.5 的 `coap-client`**（非本仓库代码）驱动真实 DTLS-PSK 监听器，覆盖握手、GET/PUT/DELETE、CON/NON、Block1 分块上传、错 PSK、未知身份、明文打到 DTLS 端口被拒；`run/report.json` 是机器可读结果。Observe 通知仍只有自编对端（`coap_codec` + 裸 UDP socket）证据，**不**由 libcoap 覆盖。
- **每端点限流不识别身份**：UDP 源地址可伪造；令牌桶只限速、不做认证（与 MQTT-SN 同姿态）。**4.03 只来自容量路径**（`max_observes`）：plain UDP 下 `principal = undefined`，`broker_security:authorize/2` 直接放行；`require_auth` 列上 `coap`（明文）会让 app **拒绝启动**（`coap_app_SUITE` 钉住）。**S11-C 之后** ACL 在 `transport => dtls` 的 listener 上生效（`acl_denies_on_dtls` 钉住），明文 listener 上仍不可达。
- **单节点**：CoAP 前端只在本节点读写 retained/日志；跨节点语义与其它协议一致，由既有层决定。

### 4.24.5 S11-A 本套件抓到的真实缺陷

首轮 CT 全红，四个都是**实现缺陷**而不是测试写错，且都由「真实 socket + 真实字节」暴露：

1. `coap_resource` 的尺寸上限写成 `Payload =< broker_limits_limit()`——binary 与 integer 比较在 Erlang term order 里恒为 `false`，于是**每个写请求都回 4.13**。改为 `byte_size(Payload) =< …`。
2. `coap_listener` 的回复只回显了 token，**漏回显 Message ID**，所有 ACK 的 ID 都是 0：客户端无法把响应配到请求上，去重也失去可观测性。
3. `coap_listener` 把 `gen_server` 状态写成 `send/4` 的返回值 `ok`（去重命中与 NON 两条路径），下一轮维护 tick 直接 `function_clause` 崩溃。改为「发包后返回 State」。
4. 令牌桶**计算了剩余令牌却从不写回**，于是限流形同虚设（洪泛用例里第三个请求照样被应答）。改为扣减并落表。

另有三处是**测试自身的字节对齐错误**（TKL 位、空 payload marker、扩展 delta/length 的构造），修的是套件不是生产代码——列出来是因为它们说明「自编客户端 + 自编服务端」会互相掩盖错误，真实第三方客户端（Gate 的 libcoap 项）不能用自编对端替代。

### 4.24.6 Observe（RFC 7641，S11-B 追加 2026-11-15）

**是什么**：在 S11-A 的请求/响应面上加 `Observe` option 的注册 / 通知 / 取消。订阅与游标**完全复用** `broker_subscription` + ADR-013 cursor——没有第二套订阅真相、没有 `pg2` 扇出（ADR-031 §D2），adapter 只持「关系 ↔ SubRef」映射。

| 项 | 行为 |
|---|---|
| 注册 `Observe=0` | GET 照常应答**当前表示**（piggybacked 2.05 + `Observe:0`，**不是**裸 2.01）；同时 `broker_subscription:subscribe(<<"coap">>, Destination, 0, Tenant)` + `attach(listener, persist=false)` |
| `ClientId` | 固定 `<<"coap">>`：**所有观察共用一个匿名内核会话**，区分粒度是 filter（= destination，按 §D4/OQ-5 的 path→destination 映射），不是会话 |
| notify pid | **listener 自己**（`coap_observe` 纯函数只算策略，无子进程）：`{broker_deliver,…}` → 对 `dest` 匹配的每条关系各发一条通知；`{active,100}` 预算不受影响（通知是发送不是接收） |
| 通知形状 | CON 或 NON（**本实现选择镜像注册请求的类型**；RFC 7641 §4.5 把每条通知的类型交给服务端决定、并不绑定请求类型——这是一处工程选择，不是规范强制）+ `2.05` + `Observe` = 递增序列（0..2^24-1，`(Seq+1) band 16#FFFFFF`）+ 复用注册 token + 镜像 `content_format` |
| CON 通知 | **datagram 级重传**（ADR-031 §D3）：发 CON、记 `pending[{IP,Port,MsgId}] = {关系, 字节, 剩余次数, timer}`；`ACK_TIMEOUT`（2000 ms）内未确认则按 timer 精确定位重发，`MAX_RETX`（3）次后放弃该关系。**不是 QoS 1、不落盘、不在内核重投** |
| NON 通知 | **至多一次**：发一个 NON，不重传、不超时、不记 `pending`。丢失是协议固有 |
| 空 ACK（RFC 7252 §4.1） | TKL=0、**无 token**，只能按 **Message ID** 关联 → 取消该条重传 timer，关系**存活**（序列已推进） |
| 空 RST（RFC 7641 §4.5） | 同样无 token，按 **Message ID** 关联 → 取消重传 + **注销关系**；查找**限定在发送者端点** `{IP,Port,_}` 内（16-bit Message ID 空间可枚举，若不限定，任一客户端能猜/看到一个 ID 就拆掉别的端点的观察）。未知 id 的 RST **不崩、关系存活** |
| NSTART=1（§4.5.1） | 同一关系的新 CON 通知**替换**仍未确认的旧通知（先取消旧的），`pending` 恒 ≤ 关系数 |
| `Observe=1` 注销 | 按常规 GET 应答（当前表示，无 `Observe` option），并注销关系；注销不存在的观察不是错误（§4.1：处理 GET as usual） |
| 刷新（同 token re-GET） | 保留序列（§4.4，通知永不倒退），清掉继承的未确认通知 |
| `Max-Age` 兜底 | 每关系取客户端 `Max-Age`（缺省 30 s），钳到 `[1 s, observe_max_age_s]`；静默超过窗口即关系消亡（1 s tick 上的 `sweep_observes/1`） |
| 双粒度回收 | `maybe_unsubscribe/2` 只在**没有其它活关系**观察同一 dest 时退订共享 filter；`maybe_detach/1` 只在关系表**空**时 detach 共享的 `<<"coap">>` 会话（共享 ClientId 使 `detach` 会连带拆掉所有观察） |
| 有界表 | `observes`（`{IP,Port,token}` → 关系，上限 `max_observes` 默认 4096）+ `pending`（`{IP,Port,MsgId}` → 未确认通知，≤ 关系数）；满时**拒绝新的 `Observe=0`** 回 `4.03`（刷新的关系不占新槽） |

### 4.24.7 S11-B 抓到的真实缺陷（Observe）

五条都是**实现缺陷**，全部由「真实 socket + 真实字节 + 可枚举的 16-bit Message ID」暴露，且都是 S11-A 自编对端**测不出来**的那类（因为 S11-A 没有 Observe）：

1. **空 ACK/RST 不带 token，只能按 Message ID 关联**：首版把 `pending` 键成 token，真实客户端回的空 ACK（TKL=0）**永不命中**，于是每条观察在 `1 + MAX_RETX` 帧之后被自己拆掉——ADR-031 §D3 的可靠性目标整个失效。改为 `pending[{IP,Port,MsgId}]`，值里再存关系键。
2. **共享订阅必须按「目的地」退订**：所有观察共用一个 `(<<"coap">>, Filter)` 订阅，首版在任一关系注销时直接 `unsubscribe`，**两个客户端观察同一 destination**（常态）时后到者的通知被静默饿死。改为 `maybe_unsubscribe/2` 仅在无人再观察该 dest 时退订（`observe_two_observers_same_dest_both_notified` 是护栏）。
3. **NSTART=1 缺失 → `pending` 每关系无界**：每次 publish 的 CON 通知都新增一条未确认项，慢客户端能把表涨到与 publish 速率成正比。改为同关系新通知先替换旧通知，表恒 ≤ 关系数。
4. **RST 缺端点作用域 → 可跨端点拆观察**：`observe_by_notify_id/4` 首版扫全表匹配 `req_id`，而 Message ID 是 16-bit、可枚举/可观测，任一客户端能拆别人的观察。改为按 `{IP,Port,_}` 限定发送者端点（并新增 `observe_rst_is_endpoint_scoped` 回归护栏——去掉 `when SIP=:=IP,SPort=:=Port` 该用例即失败）。
5. **未通知的关系没有 `req_id` → RST 让 listener 崩溃**：`observe_by_notify_id/4` 硬匹配 `#{req_id := Id}`，而刚注册、尚未收到第一条通知的关系（GET-Observe 到下次 publish 之间的**稳态**）没有该键，fold 触发 `function_clause` 打死 listener（one_for_all 1/5s 重启）。任一未认证来源发一个空 RST 即可触发。改为 `maps:get(req_id, Rel, undefined)` 的全函数，并在 `relationship()` 类型里补 `req_id => non_neg_integer()` 让 dialyzer 能捕获回归。

另有一处**语义降级**而非缺陷：`observe_acl_denied` 用例原本期望 4.03，实测 plain UDP 下 `principal = undefined`、`authorize/2` 直接放行，因此改名为 `observe_plain_udp_principal_is_allowed` 如实钉住「S11-B 的 4.03 只来自容量路径」，真正基于 ACL 的拒绝留 S11-C 的 DTLS 客户端身份（见 §4.24.4 与 `coap_app_SUITE` 的 `require_auth` 负控）。

### 4.24.8 DTLS（RFC 7252 + DTLS 1.2，PSK；S11-C 追加 2026-11-16）

> **本节只记录 S11-C 的 PSK 交付事实**（当时是 PSK-only、cert-free）。**证书 / mTLS 已由 S11-D 补齐**，见 §4.24.10；本节「无证书」的措辞对 PSK 模式仍成立，对 cert 模式已被后者取代。

**是什么**：在同一个 `broker_proto_coap` app 里，给 listener 加 `transport => dtls` 分支——CoAP 报文原封不动地跑在 DTLS 1.2 之上（RFC 7252 §9 的 `coaps`，默认 5684）。**PSK-only、cert-free**：`ssl:listen` 不带任何证书，只启用 PSK 套件，客户端用 `psk_identity` 而非证书证明自己。DTLS 之前的设计（编解码 / 资源映射 / Observe / 去重 / Block1）**一行不改**——加解密是 `ssl` 的事，listener 只多一层「socket 从哪来 + 这个 peer 是谁」。

| 项 | 行为 |
|---|---|
| 套件 | `ssl:cipher_suites(anonymous, 'dtlsv1.2')` 里只留 `key_exchange ∈ {psk, dhe_psk, ecdhe_psk}` 且 `cipher ∈ {aes_128_gcm, aes_256_gcm, aes_128_ccm, aes_256_ccm, aes_128_ccm_8, aes_256_ccm_8}` 的项；`verify => verify_none`（无证书可验）。与 `coap_dtls_SUITE` / 容量 bench 用的是**同一份**筛选逻辑 |
| 身份 → PSK | `broker_security:psk_for_identity/1`（**新增导出**）：`SHA-256("unifiedmq-coaps-psk" ‖0‖ Identity ‖0‖ Realm ‖0‖ Password)`，服务端从 `users` 表自己派生；口令**不过线**（与 TURN `long_term_key/2` 同一先例：服务端派生、客户端用同一 KDF）。identity/realm 含 `0x00` 直接拒绝派生（分隔符歧义），password 不受限 |
| realm | `broker_security.coaps`（`#{realm => binary()}`，缺省 `<<"unifiedmq">>`）——**不塞进 `broker_security_tls`**：那是证书导向的封闭 map，塞 DTLS realm 会污染其语义并向 dialyzer 撒谎 |
| 身份 → 主体 | 握手成功后 `principal` = PSK identity，`tenant` 取自同一张 `users` 表。于是 `coap_resource:authorized/3` 的 `authorize/2` **第一次真正能拒绝**（`acl_denies_on_dtls` / `tenant_isolation_on_dtls`） |
| 串行握手 | 一个 `coap_dtls_acceptor` 进程串行跑 `transport_accept → handshake → drain identity → offer → controlling_process → 移交`。**串行是身份归属的决定性约束**：PSK identity 只在 `user_lookup_fun` 里可见（`broker_security` 的 auth 回调必须写到 listener 的 `#st`），该回调同步跑在 `ssl:handshake/2` 内；并发握手时一条 identity 消息无法归属到某条连接（实测：被拒身份串进下一条连接） |
| 未知身份 | 回**诱饵密钥**而不是 TLS alert（设计 §4.4）：实测未知身份 alert 在 20–200 ms 返回、「用户存在+口令错」走 Finished 校验失败 → 客户端 3 s 超时，二者**可区分** ⇒ 用户名枚举 oracle。诱饵 = `SHA-256("unifiedmq-coaps-psk-decoy" ‖0‖ 每 listener `crypto:strong_rand_bytes(32)` ‖0‖ Identity)`，重启即变；`unknown_identity_is_refused` 断言两条错误路径的**错误项完全相等** |
| 双上限 | `max_dtls_sessions`（全局）+ `dtls_max_sessions_per_principal`（每主体）——都在 listener 的 `admit_session/4` 判定，acceptor **不做容量判定**（它只负责握手与移交） |
| 移交 | listener 在 `{dtls_handshake_ok, …}` 里**先**记会话、再答 `{dtls_admit, ok}` 或 `{dtls_admit, refuse}`；acceptor `controlling_process` 后发 `{dtls_owned, Sock}`，listener **此刻**才 `setopts({active, N})`（非 owner 设 `active` 会 `ok` 但静默错投）。移交失败/超时补发 `{dtls_abandoned, Sock}`，listener 用 `drop_session/2` 释放记录（否则该槽永久泄漏、`{ssl_closed,_}` 永不到来） |
| 关闭清理 | listener 关闭时 `peers`/`socks`/`idents`/`principal_sessions`/`observes`/`pending` **六张表归零**；额外用「同身份可重连」证明计数真释放（`dtls_close_cleans_up` / `dtls_abandoned_releases_slot`） |
| 启动门控 | `broker_proto_coap_app:guard/0` 分协议判定：`require_auth` 含 `coap` → `{error, {require_auth_unsupported, coap}}`（明文无法承载凭据）；含 `coaps` 但存在非 DTLS listener → `{error, {require_auth_needs_dtls, coaps}}`（`coap_app_SUITE` 两例钉住） |
| capabilities | `broker_security:credential_capable/0` 追加 `<<"coaps">>`——与 `mqtt`/`mqtts`/`wss`/`turn` 同姿态，安全审计面（§12.6）据此识别「该协议能带凭据」 |
| 出向 | `send_to/4` 统一：明文走 `gen_udp:send`、DTLS 走 `ssl:send`；`ssl:listen`/`ssl:connect` 一律 `{mode, binary}`（否则出 iolist、`coap_codec:byte_size` `badarg`）；`ssl:sockname(L)` 返回 `{ok,{Addr,Port}}`、DTLS 分支必须解元组 |

**DTLS 上不变的东西**（这是设计的关键判据）：CON 去重、Block1 重组、令牌桶、`{active, N}` 收包预算、Observe 的 `pending`/`NSTART=1`/`Max-Age` 全都**在明文那一层之上照旧**——`on_packet/4` 收到的已经是解明文的 CoAP 字节，DTLS 只是把「socket 从哪来」换掉。`dtls_con_dedup` / `dtls_observe_registers_and_notifies` 是这条判据的护栏。

### 4.24.9 S11-C 抓到的真实缺陷（DTLS）

三条都是**实现缺陷**，都由「真实 DTLS 客户端 + 真实 socket + 可观察的表」暴露：

1. **移交失败的会话记录永久泄漏**（规格复审 B1）：listener 答 `{dtls_admit, ok}` 时**先**记会话，之后 acceptor 才 `controlling_process/2`；一旦移交失败（或 offer 超时），acceptor 只 `close` socket，而记录的唯一清理触发 `{ssl_closed,_}` 需要 listener 持有 socket——**永不到来**。后果：`peers`/`socks`/`idents`/`principal_sessions` 每失败一次泄漏一个槽，客户端可把会话表打满。修复：acceptor 两条路径都发 `{dtls_abandoned, Sock}`，listener 复用 `drop_session/2`；`dtls_abandoned_releases_slot` 移除分支即红。
2. **双路径身份 drain 承重但没测**（规格复审 B2）：acceptor 在「拒绝路径」和「成功路径」各 drain 一次身份消息，删掉所有 flush 后套件照样全绿，而 acceptor 邮箱随每次拒绝增长。修复：`identity_does_not_leak_between_handshakes` 断言连续拒绝后邮箱**不累积**（≤1——失败握手的 lookup 可能晚于该路径 drain，属良性残余），且好坏交错会话各写自己的 tenant。
3. **诱饵密钥 vs TLS alert 的可区分性**（实测发现）：初版对未知身份直接 `alert`——与「口令错」在时延与错误形态上都不同，等于把用户枚举做成一个可靠性不同的信号。改为诱饵密钥（§4.24.8 未知身份行），`unknown_identity_is_refused` 断言两条路径错误项相等。

另有两处**测试/工程**而非产品缺陷，一并留痕：`{active, N}` 在非 owner 上调用返回 `ok` 但静默错投（必须在移交后才 arm）；半死 DTLS 客户端 `ssl:close/1` 会从 `dtls_client_connection:init` 抛 `{bad_action_from_state_function, …}`，容量 bench 因此改用 `spawn_monitor` + `catch`（报告 §5 第 3 条）。

#### 4.24.9.1 libcoap 互操作又抓到两条 Block1 缺陷（2026-11-16）

ADR-031 §D7 把「与 libcoap 的分块往返」留给真实第三方证据裁定，不假定互通。补做 `test/protocol-compatibility/s11c/libcoap/` 时，真实 `coap-client v4.3.5` 一次暴露两条**实现缺陷**——自编对端（同 token、回下一块号）恰好把两条都掩盖了：

1. **`2.31 Continue` 回了下一块号，不是收到的块号**（`continue_reply/3` 回 `Num + 1`）。RFC 7959 §3.2 Figure 7 明确：请求 `1:0/1/128` 应答 `1:0/1/128`，`NUM` 是对刚存储那块的确认，客户端自己推下一块。回 `Num+1` 让部分客户端重复/跳块。修复：回收到的 `Num`；`block1_reassembles_a_multidatagram_body` 的断言由 `{1,true,16}` 改为 `{0,true,16}`，改回旧值即红。
2. **重组流按 token 建键，但 libcoap 每块换 token**（`block1_stream/5` 的键含 `coap_codec:token/1`）。libcoap 实测：block 0 token 为空、block 1 带 8 字节 token，而 `Request-Tag`（RFC 9175 §3.1，option 292）**稳定不变**。按 token 建键 → 第一块开一条流、第二块查不到 → 回 `4.08`；更糟的是某些 SZX 下**先回 2.04 却什么都没存**（GET 回 4.04），即「假成功」。修复：键优先用 `Request-Tag`，缺省退回 token；`block1_keyed_by_request_tag_across_changing_tokens` 复刻 libcoap 的「空 token + 变 token + 固定 Request-Tag」，移除 `block1_tag/1` 即红。

修复后实测（真实 libcoap，1000 B body，SZX 256/512/1024）：分块 PUT 后 GET **逐字节一致**。同时确认第三条是**已声明的限制而非缺陷**：当时服务端不做 Block2，libcoap 默认接收 PDU 1500 B，任何 >约 1.1 KB 的响应被客户端丢弃——2 KB payload 能写不能读（§4.24.4 已据此改写误导性的「65535 上限」措辞）。**后续更新（2026-11-20）**：服务端 Block2 分块已落地（§4.24.4），该「能写不能读」限制随之解除。

### 4.24.10 S11-D 追加（2026-12-01）：`coaps` 证书 / mTLS

**是什么**：S11-C 把 DTLS 交付成 PSK-only、cert-free，并把「证书/mTLS」写进 ADR-031 的「已决非目标」。S11-D 推翻该非目标，把 ADR-031 D5 原本的 P0 意图补回：`coaps` 复用 `broker_security_tls` 的**同一份**服务器证书与 CA（与 MQTT/WSS 同一 `tls` 块），客户端证书 subject CN 作为 username 查**同一张** `users` 表——**零新增凭据存储**（守 ADR-031 §53）。

| 项 | 行为 |
|---|---|
| 自动分叉 | `coap_listener:init_dtls/1` 调 `resolve_credential_mode/0`：`broker_security.tls` 配了服务器证书（`enabled => true` + `certfile` + `keyfile`）→ **cert**；否则有 `users` → **PSK**。`broker_security.coaps.credential_mode => auto / psk / cert`（缺省 `auto`）可显式钉死——例如 MQTT 开 TLS 但想 `coaps` 留 PSK 就设 `psk` |
| 证书来源 | `broker_security_tls:dtls_listener_opts/0`（**新导出**）：与 `listener_opts/0` 同一 `certfile`/`keyfile`/`cacertfile`，但 `versions => ['dtlsv1.2']`；`tls` 未启用时返回 `[]`（与 TCP 路径同姿态） |
| 套件 | `cert_dtls_suites/0`：`ssl:cipher_suites(all, 'dtlsv1.2')` 里只留 `key_exchange ∈ {ecdhe_rsa, ecdhe_ecdsa}`（前向保密）且 `cipher ∈ {aes_128_gcm, aes_256_gcm, chacha20_poly1305}`（AEAD）；服务器证书类型选 `ecdhe_rsa`/`ecdhe_ecdsa` |
| 身份 → 主体 | 握手后 acceptor 用 `ssl:peercert/1` 取对端 DER，`broker_security_tls:common_name/1`（**新导出**，`public_key:pkix_decode_cert` 取 subject CN，坏输入返回 `undefined` 不抛）解出 CN；CN 即 username，`principal` = CN、`tenant` = `tenant_id(CN)`。ACL / 租户与 PSK **同一套**（`acl_denies_on_cert` / `tenant_isolation_on_cert` 钉住） |
| verify 三态 | `verify_peer`+`fail_if_no_peer_cert=true` = **强制 mTLS**（无证书握手即失败；CN ∉ `users` → `refuse unknown_principal`）；`verify_peer`+`false` = 可选证书（无证书视为加密-only）；`verify_none` = **加密-only**（不请求客户端证书，`principal = undefined`、ACL 无法拒绝，与明文 UDP 同口径）。语义完全沿用既有 `broker_security_tls` 的两个旋钮，不新增开关 |
| 不默认自签 | `verify_peer` 必须配 `cacertfile` 走既有 CA 链；仓库不附带任何自签证书（守 ADR-031 §52） |
| 不变的部分 | 串行握手（一个 acceptor 一次先一个，cert 模式同样如此）、`max_dtls_sessions` / `dtls_max_sessions_per_principal` 双上限、关闭时各表清理、`{mode, binary}` 出向、`broker_security:credential_capable/0` 的 `<<"coaps">>` 全**照旧** |
| 向后兼容 | `broker_security.tls` 未启用（缺省）时 `coaps` 行为与 S11-C **逐字节相同**：仍 PSK、仍 cert-free。这是「不破坏既有部署」的硬约束（`psk_still_works_when_cert_disabled` 钉住），既有 `coap_dtls_SUITE` **17/17 零回归** |

**证据**：`coap_dtls_cert_SUITE`（**新套件**，8 例）跑真实 DTLS 1.2 双向证书——openssl 在 `/tmp` 生成临时 CA/服务端/客户端（不落仓库、不自签出厂），服务端 `verify_peer`+`cacertfile`+`fail_if_no_peer_cert`，客户端 `verify_peer`+SNI；用例覆盖接受（CN→principal→tenant）、无证书拒、未知 CN 拒、ACL allow/deny、租户隔离、`verify_none` 加密-only、PSK 回退。**两条源码级变异**证明非退化：把 `?OID_CN` 指向伪 OID（`common_name/1` 恒 `undefined`）→ 只打红 4 条 CN 依赖例；把 `allow_anonymous/1` 的 cert 分支强制 `false` → 只打红 `verify_none_is_encryption_only`。

**真实第三方客户端证据**：[`test/protocol-compatibility/s11d/libcoap/`](../test/protocol-compatibility/s11d/libcoap/) 用 **libcoap `coap-client` v4.3.5**（非本仓库代码）驱动真实 mTLS 监听器，**7/7 PASS**：正例（`/.well-known/core`、PUT/GET 往返、3000 B 分块写入后按 Block2 读回逐字节一致）与负例（未知 CN、无证书、异 CA、明文打 DTLS 端口）全覆盖；证书负例断言的是**服务端**证据而不是只看客户端失败——从客户端看「TLS 失败」与「准入拒绝」长得一样，所以 `mtls-unknown-cn` 要求节点 `notice` 日志里**出现** `coap dtls session refused (unknown_principal)`，而 `mtls-no-client-cert` / `mtls-wrong-ca` 要求它**不出现**（握手就没过，压根没到准入）。两条变验证实非空转：把 boot 姿态改成 `verify_none` → `mtls-no-client-cert` 红；把 `nobody` 加进 `users` → `mtls-unknown-cn` 红。`report.json` 是机器可读结果。

**本阶段没有抓到产品缺陷**（如实声明）：暴露的坑都在**测试夹具**——`openssl x509 -req` **不复制** CSR 的扩展，服务端证书必须用显式 `-extfile` 写入 SAN/EKU，否则客户端的 hostname 校验失败、看起来像产品 bug；新套件的 `set_or_unset/3` 最初吞掉 `undefined`，把 `tls` 环境泄漏给后续套件（证书路径指向已删除目录），一次全量 CT 因此塌成 **217 失败 / 497 跳过**，改为 `application:unset_env/2` 后 **2310 通过 / 1 失败**（该 1 例是既有 flaky，见下）。这两条写进套件注释，避免下一轮重复踩。**未做**：OSCORE（RFC 8613，紧随其后的独立 spec，已由本行下方的 §4.24.11 交付）、CoAP over TCP/WebSocket、DTLS 会话恢复。

### 4.24.11 S11-E 追加（2026-12-02）：OSCORE（RFC 8613）端到端保护

**是什么**：S11-D 交付了 `coaps`（DTLS 证书/mTLS），但 DTLS 是**逐跳**保护——报文在 DTLS 终止点（本 broker）解明文，无法端到端穿过中间代理，也不能在明文 UDP 上单独提供保护。S11-E 补上 **OSCORE（RFC 8613）**：应用层 AEAD，可单独跑在明文 UDP 上，也可**叠在 DTLS 之上**成双层保护。逐 listener 用 `oscore => disabled | optional | required` 选姿态（默认 `disabled`，行为与改进前逐字节一致——不启用时**一个 store 进程都不起**）。

| 项 | 行为 |
|---|---|
| 算法 | AES-CCM-16-64-128（RFC 8613 §4.3.1），HKDF-SHA-256 派生（§4.2）。**只有这一种 COSE 算法**；其它算法不做（见下方非目标） |
| 上下文 | 在 `broker_security.users` 每条记录的 `oscore` 子 map：`master_secret`（32 字节 / 64 hex，**只允许显式配置，缺失即启动失败**）、`master_salt`、`id_context`、`local_id`、`peer_id`、`replay_window`。键/RID 全部 **hex 字符串**（裸二进制被拒 `{bad_hex, local_id}`） |
| `local_id`/`peer_id` | 服务端的 `local_id` 是自己的 sender id、`peer_id` 是对端的；**客户端配置里两者正好互换**——这是唯一容易配反的地方，配反的表现是每帧 4.01 |
| 重放窗口 | 单进程 `coap_oscore_store` 持有全部上下文与窗口；`high`（最高 PIV）+ 位图（RFC 8613 §7.4），默认 32 槽、上限 63。**先认证再前进**：先验 tag，通过后才推进窗口，避免伪造 datagram 拖动窗口（单包 DoS） |
| 持久化 | `<data_dir>/oscore/<user>.<kid>.window`（temp-file + fsync + rename，torn 写不可能）。默认 `oscore_replay_mode => durable`；`memory` 重启后窗口清零、旧 PIV 可重放（**默认不选**）。`oscore_flush_advances`（默认 64）是崩溃窗口的上界；`= 1` 是每请求 fsync 的高保证档 |
| 管线 | 令牌桶 → 解码 → CON 去重（缓存的是**受保护字节**）→ OSCORE 解保护（先认证）→ 重放 accept → 资源层 → 保护回包（复用请求 nonce，无 PIV/kid——broker 从不持有发送序列号，唯一持久状态是**接收**窗口） |
| 姿态语义 | `disabled`：收到选项 9（关键选项）回 **4.02**（不假装能忽略）；`optional`：明文与受保护都收；`required`：**拒绝一切明文**（含 `/.well-known/core`，4.01）——同一端口只有一种安全等级 |
| 与 DTLS 正交 | `transport => udp` + `oscore => required` = 纯应用层保护；`transport => dtls` + `oscore => required` = 先握手再端到端。两层都不影响内核路径 |
| 身份/ACL | 解保护后从上下文映射到 `users` 键（`principal`），`tenant` 走 `broker_security:tenant_id/1`；解保护后立即查吊销（4.01）。ACL 与 DTLS/PSK 同一套 |
| 错误应答 | **一律明文、不带 OSCORE option**（RFC 8613 §6）：4.02（disabled 收到 option 9 / 非规范内部报文 / 不支持的选项）、4.01（未知上下文 / 解密失败 / 内部带 OSCORE / 重放 / 上下文不可用 / 主体不在 `users` / `required` 收到明文）、5.03（ACL 拒绝）。失败应答不能依赖调用方可能已丢失的上下文 |

**证据**：
- **RFC 字节向量**：`coap_oscore_SUITE`（19 例）逐字节比对 RFC 8613 附录 C.1–C.7（含 C.4/C.5/C.6 的 nonce/AAD/AEAD 中间量）；`coap_oscore_cbor`/`coap_oscore_context` 的派生在 `coap_oscore_SUITE` 与 `coap_oscore_context` 用例里钉住。
- **窗口/持久化**：`coap_oscore_replay_SUITE`（21 例）覆盖顺序/乱序/窗口外重放、`high` 前进时位图平移、export/import 往返、未刷盘 tail 重启后可重放、已刷盘 PIV 重启后仍拒绝、损坏窗口 fail-closed、**刷盘后重置 `advances` 的分期计数**（`a_flush_resets_the_amortisation_counter`）。
- **管线/身份/门控**：`coap_oscore_listener_SUITE`（14 例）覆盖 `required` 拒明文（含 `/.well-known/core`）、`disabled` 对 option 9 回 4.02、identity/ACL/吊销、重复 CON 得到**同一份**受保护回包、非目标选项回 4.02；`coap_app_SUITE`（9 例）覆盖 `require_auth` 把「全 `oscore => required` 的 UDP listener」视为可满足，与 `optional` listener 的拒启负控。
- **真实第三方客户端**：[`test/protocol-compatibility/s11e/libcoap/`](../test/protocol-compatibility/s11e/libcoap/) 用 **libcoap `coap-client` v4.3.5（`-DENABLE_OSCORE=ON`）** 驱动真实 OSCORE listener，**8/8 PASS**（`-E conf` 走真实 OSCORE 会话：握手/GET/PUT/DELETE、重放被拒、明文被拒、unknown kid 等）；`report.json` 机器可读，harness 经**变异验证**（改动一处必打红对应用例）。
- **四条源码级变异各自只打红对应用例**（见 Task 10 记录）：nonce 少一个 S 字节 → C.1/C.4 红；重放判定先于去重 → `duplicate_con_gets_identical_protected_reply` 红；principal 退回 `endpoint_identity/2` → `identity_and_acl_apply` 红；刷盘从不写 → `an_unflushed_tail_is_accepted_again_after_restart` 红。
- **容量**：`docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`（RTT ≈ 明文 2.3×、单 listener ~1.9k req/s 见顶、`flush_advances=1` ≈ 390 req/s）。

**容量与「代价落在哪里」**：OSCORE 把明文往返从 ~188 µs 抬到 ~430 µs（+242 µs），并发吞吐约为明文的 1/3；叠加在 DTLS 之上再加 ~166 µs（`2026-12-02-s11e-oscore-capacity.md`）。瓶颈是**单进程串行**（listener + store 两次同步调用），不是 AEAD；conc 8→32 吞吐不升反降。测量本身抓到一个真实缺陷（`advances` 累计不归零，致第 64 个请求之后每请求 fsync），已修复并加回归（见容量报告 §4）。

**非目标（含行为，不只是文字）**：**OSCORE + Observe/Block-wise v1 不叠加；`required` 部署没有通知能力，大于单数据报的表示无法分块读取**（Inner Observe 按 elective 规则忽略、Inner Block1/Block2 回 4.02、Outer Block1/Block2 与 Size1/Size2 透传/忽略、Proxy-* 回 4.02）；group OSCORE、附录 B.1.2 Echo 恢复、OSCORE over TCP、AES-CCM 以外的 COSE 算法均不做。`oscore_replay_mode => memory` 重启后任一旧 PIV 可被重放，默认不选；nonce 唯一性 ⇔ 同一 `(kid, PIV)` 至多被接受一次，崩溃最多丢 `oscore_flush_advances - 1` 次前进（默认 64 即最多 63 个已接受 PIV 可能重放，要一条不丢就设 1）。这些在 `docs/security.md` §12.6.1 逐条留痕。

### 4.24.12 S11-F 追加（2026-12-02）：Observe 跨节点与崩溃恢复（RFC 7641）

**是什么**：S11-B 把 Observe 映射到订阅层，但观察关系表在 `coap_listener` 进程内存里，listener 重启即空、跨节点不可见（S11-B 收口时如实冻结为非目标）。S11-F 关闭它，**拆两阶段**：**Phase 1 = 单节点崩溃/重启恢复**（节点本地 durable store + 启动重 attach），**Phase 2 = 跨节点故障转移**（ra 复制注册表 + 本地 ETS 镜像 + 并集重载）。出厂默认不变：`observe_store_mode => memory`（不起 store 进程），`broker_cluster, members` 单节点（不起 ra facade），**逐字节零回归**。

| 项 | 行为 |
|---|---|
| 持久键（D1） | `Key = {key_kind, key}`：有 binary `principal`（DTLS/OSCORE）用 `{principal, P}`；否则 `{endpoint, {IP,Port,Token}}`（明文 UDP）。运行时热路径仍按 `{IP,Port,Token}` 索引，持久键只用于 registry 寻址 |
| 节点本地 store（Phase 1） | `coap_observe_store`：整表 temp/fsync/rename 到 `<data_dir>/observe/observes.ber`，每次 `put/3` 落盘（不只 `terminate/2`，真 crash 不会跑 terminate）；读不出的文件降级为空而非拒启。`memory` 模式只持内存 |
| ra 注册表（Phase 2，D2） | `coap_observe_registry`（纯核心）+ `coap_observe_ra`（facade，ctl 名 `coap_observe_ra_ctl`）+ `coap_observe_ra_machine`（`ra_machine`）。ra 组 `coap_observe`、server id `{coap_observe_ra, Node}`，与 `broker_cluster_meta` 共用 `<data_dir>/ra`；`register`/`deregister`/`checkpoint` 是 ra Op，**读全走本地 ETS 镜像** `coap_observe_ra_mirror`（ADR-010，数据路径不碰 ra） |
| 写路径 | `ra:process_command({?SERVER, node()}, Op, Timeout)`——**不能**用 `{local, ServerId}`（ra 不接受）。这是唯一共识往返，只在低频事件发生 |
| 重 attach（Phase 1+2） | `reload_observes/1` = `maps:merge(ra_all(), local_all())`（本地键冲突时本地胜），逐条 `reload_one/6`：`broker_subscription:subscribe(<<"coap">>, Filter, 0, Tenant)` 拿回同一 SubRef（`persist=true`，D4）+ `attach/3` 幂等 + 从 `checkpointed_seq` 续号 |
| seq 检查点（D6） | 每 `observe_seq_checkpoint_advances`（默认 64）次通知**或** `observe_seq_checkpoint_ms`（默认 1000）取先到者落一次；`= 1` 为每通知一次的高保证档。**只有存在节点本地 store 时才触发**，否则 seq 前进不进镜像/盘 |
| 诚实合约 | 关系 survive 并恢复；跨故障间隙**at-most-once**（可能丢一条，绝不损坏/乱序/重复/回退序列）；**不是** QoS 1 |
| `pending`（D5） | **不持久、不复制**；恢复/故障转移后丢弃。代价是间隙内在途通知丢失，正是 at-most-once 的来源 |
| 故障转移（D7） | 明文 UDP 的 `{IP,Port}` 跨节点稳定**依赖源保持 + 重钉的 LB**（理想 floating VIP）；DTLS/OSCORE 走 principal 键、不依赖此假设。本实现不做 LB、不做客户端重定向 |
| principal 键边界 | DTLS/OSCORE 关系 Phase 1 **只持久化、不自动重 attach**（transport 无法确定性重建）；客户端重连重新 `Observe=0` 即恢复。如实声明，非缺陷 |
| 门控 | store 子进程：`observe_persistence=true`（默认）且 `observe_store_mode=durable`（默认 `memory`）；ra facade 子进程：`members` 长度 > 1，`restart => transient`（组起不来不拖垮 `one_for_all`） |

**证据**：CoAP **九套 111 例全绿**——`coap_listener` 25 / `coap_observe` 10 / `coap_observe_store` **6** / `coap_observe_registry` **7** / `coap_observe_dist` **4** / `coap_dtls` 17 / `coap_oscore` 19 / `coap_oscore_listener` 14 / `coap_app` 9。跨节点故障转移用例 `cross_node_failover_continues_observe` 在**两个真实 peer 节点**上跑：A 的真实 listener 观察并通知（`advances=1` → 每次通知检查点进 ra 镜像），停 A、B 起全新 listener（B 本地 store 为空 → 唯一来源是复制镜像），publish 重钉到 B 后继续向**同一客户端 socket** 发通知，`Seq2 > Seq1`、同 token。`coap_observe_dist` 单套件连跑 4/4 稳定。变异：facade 退化为本地 stub → `cross_node_mirror_converges` 红；单节点重载禁用 → `observe_survives_listener_restart` 红。决策与 bug 记录见 [ADR-038](adr/038-coap-observe-recovery.md)；安全面见 [`docs/security.md`](security.md) §12.6。

**踩到并修掉的真 bug**：`reload_observes` 最初写 `case Merged of #{} -> St; _ -> fold`——Erlang 的**空 map 模式 `#{}` 匹配任意 map**，对非空注册表永远命中、fold 成死代码，单节点恢复被静默禁用（`observe_survives_listener_restart` 变红）。改成直接 `lists:foldl`（空 fold 出 `St` 不变）。教训：判空用 `map_size/1`，别用 `#{}` case。

**非目标（不变）**：exactly-once 通知、`pending` 持久化、principal 关系的自动重 attach、Observe 通知分块（S11-E 非目标）、Observe + OSCORE 叠加、group Observe。

## 4.25 S12-C 追加（2026-11-19）：4 仓 `F-` 裁剪项逐行留痕（R-N8）

需求稿 §3.3 的 R-N8 与 Gate S12 要求「4 仓全部裁剪项（各单仓稿 §2.5 的 `F-` 条目）在能力矩阵中逐行留痕」，与 S8/S10 对每个协议「每裁剪一项留一行」的做法同构（§4.11–§4.13、§4.23.5）。**本表 42 行覆盖 4 份单仓稿 `F-` 条目的全部**（`gen_server_cluster` 10 条、`tcpbalance` 12 条、`gen_lb` 10 条、`nkdist` 10 条），每条给出**事实**与 **S12 的处置**——处置只有三种：`禁止引入`、`不借鉴 / 不做`、`已按……覆盖`。

**总口径**：4 仓**全部只作设计参考**，S12 不引入任何一仓的代码或依赖（净新增运行时依赖 0）；归属唯一真相仍是 ra 提交的 `owner/epoch`（ADR-032 D1），接入层仍是 ranch + 外部 LB（D3），再平衡器默认关闭且只搬元数据（D4/D5）。

| # | 仓库 / F-id | 事实（单仓稿 §2.5 原文口径） | S12 的处置 |
|---|---|---|---|
| 1 | `gen_server_cluster` F-1 | 仓库名含 `tcp`，源码无一处 `gen_tcp` / listener，实为 `gen_server` 集群框架 | **不**把本仓列为 TCP 集群 / 负载均衡实现（R-N2）；S12 的接入层是 ranch 前端，不是本仓模型 |
| 2 | `gen_server_cluster` F-2 | 所有客户端请求只发给 `{global, Name}` 主，备份不接客 | 只借鉴「主备」直觉；S12 的连接分摊靠外部 LB + 节点视图，不靠本仓 |
| 3 | `gen_server_cluster` F-3 | 无 epoch / 无 quorum / 无 Fencing，`global:register_name` 竞争，选举自述「不确定」 | **禁止引入**（R-N1）；成员与归属唯一真相仍是 ra 提交的 `owner/epoch`（ADR-032 D1） |
| 4 | `gen_server_cluster` F-4 | 状态更新靠 `cast` 广播闭包、无确认，闭包副作用在每个副本各执行一次 | S12 零借鉴：再平衡只搬 `(owner, epoch)` 元数据，不广播闭包、不复制状态（ADR-032 D5） |
| 5 | `gen_server_cluster` F-5 | `code_change/3` 明确未实现 | 不声称热升级；S12 未引入本仓，`broker_cluster` 自身的 `code_change` 不受影响 |
| 6 | `gen_server_cluster` F-6 | `random:uniform/1`（旧模块）、`lager` parse_transform | 禁止照搬；OTP 28.3.1 无 `random`，S12 未引入 |
| 7 | `gen_server_cluster` F-7 | 依赖 `git://…lager.git` `branch master`，无固定 ref | 不可复现构建（ADR-003），**禁止引用**（R-N3）；S12 净新增运行时依赖 0 |
| 8 | `gen_server_cluster` F-8 | `src/shandong.conf` 是无关 nginx 配置，`sup` 为空 | 证据判定为文章示例代码；不作为生产方案来源 |
| 9 | `gen_server_cluster` F-9 | README 自承「不依赖位置的服务器才适用」 | 适用范围边界已写入本节：S12 的迁移只涉及元数据，不声称「任意有状态进程可迁移」 |
| 10 | `gen_server_cluster` F-10 | 无持久化；自述依赖数据库恢复会让可靠性完全依赖数据库 | S12 的持久化仍是 WAL / `broker_storage`（ADR-011），不由本仓模型替代 |
| 11 | `tcpbalance` F-1 | README 称「选最快空闲后端 / 感知多 CPU」，源码实为 first-fit + 手工 `maxconn` | 能力矩阵不写「最快 / 加权」（R-L4）；S12 的策略接口（R-LB2）不含隐藏打分 |
| 12 | `tcpbalance` F-2 | 选择是**连接级一次性**的，无会话粘性概念 | **禁止照搬**为 Broker 前端；S12 的会话粘性由「连接生命周期钉在同一接入节点 + `proto_meta.cluster_epoch` 校验」保证（R-CL2，`broker_cluster_dist_SUITE` 新增用例） |
| 13 | `tcpbalance` F-3 | 后端 `down` 是被动、永久的，无主动健康检查 / 自动恢复 | 项目已有 `/readyz` + `broker_drain`（S12-A）；S12 做**主动健康供给**，不做被动永久标记 |
| 14 | `tcpbalance` F-4 | 全忙时 `wait_list` 无限排队 + 1s 超时清理；`get_be/1` 用 `infinity` 阻塞 | **不做内部排队**（ADR-032 D7）；超限一律显式拒绝（`broker_admission`，S12-B） |
| 15 | `tcpbalance` F-5 | 任一端关闭即整体退出，不做半关闭；代理不解析协议 | 不能承载 MQTT session / WS 升级等有状态协议；S12 不做四层代理（ADR-032 D3） |
| 16 | `tcpbalance` F-6 | 直接模式匹配 queue 内部 `{[], []}`，依赖 OTP 内部结构 | 禁止照搬；S12 未引入本仓代码 |
| 17 | `tcpbalance` F-7 | `add_be` 校验自承可传 bogus record；`reset_host(up)` 用假 EXIT 消息 | 管理 API 已做严格校验与显式事件（R-LB8，S12-A `/api/v1/node`、`drain`、`undrain`），不用消息 hack |
| 18 | `tcpbalance` F-8 | OTP R9B-0（2003）、`now()`、`error_logger`、`record/2` guard、`httpd/inets`、`.rel` 硬编码版本 | 与 OTP 28.3.1 不兼容，**禁止引入代码**，只借鉴状态机直觉 |
| 19 | `tcpbalance` F-9 | `register(balance, self())` 单例，自承不能跑多实例 | 与多节点部署冲突；S12 的再平衡器**无进程**（ADR-032 D4），不存在单例注册 |
| 20 | `tcpbalance` F-10 | `bal_sup` 的 `httpd` 子进程被注释，状态页实际可能不可用 | 不声称「自带 HTTP 运维界面」；S12 的运维面是 `broker_admin` 8090 |
| 21 | `tcpbalance` F-11 | README 自承 bug：全部后端 `down` 时客户端连入、随后某后端置 `up` 会触发异常 | 需求须覆盖「无可用节点」与「节点恢复」竞态——已由 S12-B 的 `no_ready_node_is_refused_not_queued` 覆盖 |
| 22 | `tcpbalance` F-12 | 2 Commits、2003 年代码、无测试套件 | 证据基线仅源码 + README；S12 全部结论由自建 CT 用例验证（`broker_lb_dispatch_dist_SUITE`、`broker_rebalance*_SUITE`） |
| 23 | `gen_lb` F-1 | 分发的是 Erlang 消息 `{RemoteService, Node} ! …`，无 socket / listener / acceptor | **不当** TCP 连接分发方案（R-N3）；S12 的接入是 ranch listener |
| 24 | `gen_lb` F-2 | `SelectNode` 是用户函数 + Context 可携带状态；内置仅 `round_robin/3` 且忽略 `Request` | **策略即函数**是有价值借鉴点；S12 的节点选择策略（R-LB2）按 ADR-032 D3 落在**外部 LB**，本仓只交付视图 |
| 25 | `gen_lb` F-3 | 集群不可用时 `call` 排队、**`cast` 静默丢弃**（源码注释掉排队分支） | 降级语义必须显式，**禁止静默丢弃**（R-D1）；S12 无可用节点时同步拒绝而非排队 |
| 26 | `gen_lb` F-4 | `verify_membership_loop` 退避 `2500 * 2^N` 无上限，`Times` 未使用 | 须有退避上限与最大重试（R-D4）；S12 的节点视图取自 ra，不做无上限验证循环 |
| 27 | `gen_lb` F-5 | `random:uniform/1`、`now()`、`dict`、`sets`、`error_logger` 等旧/已移除 API | 与 OTP 28.3.1 不兼容，**禁止引入代码**（R-N1） |
| 28 | `gen_lb` F-6 | `query_cluster` 依赖种子节点上名为 `admin` 的注册进程，本仓未提供 | 机制不完整；S12 的成员来自 `broker_cluster_meta`（启动配置），已如实留痕其限制 |
| 29 | `gen_lb` F-7 | `meck` 依赖为 git `"master"` 字符串，无固定 ref | 不可复现构建（ADR-003）；**禁止引入**（R-N1） |
| 30 | `gen_lb` F-8 | `.app.src` 描述写 "scylla instances"，仓库页写 "Erlang nodes" | 证据不一致，能力矩阵按源码行为描述，不按仓库描述 |
| 31 | `gen_lb` F-9 | 无共识 / 无 epoch / 无 Fencing；`nodedown` 即从集合删除 | 与 ADR-021 冲突；**不得作为成员真相**（R-S4），S12 的成员/归属只来自 ra |
| 32 | `gen_lb` F-10 | 空监督树、无可见测试源文件清单 | 证据基线限于 `gen_lb.erl` 与元数据；不作为实现来源 |
| 33 | `nkdist` F-1 | 强依赖 `riak_core` + `nklib`（app.src + 十余处模块引用） | **禁止引入**（R-N1）：第二套共识 / ring 会破坏 ADR-021；S12 净新增运行时依赖 0 |
| 34 | `nkdist` F-2 | **最终一致**系统，`join/2` 事后调和分裂状态 | 与 epoch Fencing + 多数派写入冲突；只借鉴语义不借鉴模型（R-N2） |
| 35 | `nkdist` F-3 | 节点失败即丢该节点上全部进程状态，须外部持久化 | S12 **不迁移活进程**（ADR-032 D5），故本仓的「状态必丢」风险不进入 S12 的承诺；持久化仍是 WAL / `broker_storage` |
| 36 | `nkdist` F-4 | `get_apl(DocIdx, 1, ?APP)` 只取 1 个 vnode，无副本 preference list | 无副本冗余，与 ADR-021 `replicas` / quorum ACK 不同；S12 沿用 ra 的副本模型 |
| 37 | `nkdist` F-5 | `find_proc/2` 本地 ETS 缓存，miss 才走 vnode | 可借鉴「缓存归属映射」；S12 已用 `broker_cluster_cache` 镜像 + ra apply 对账（R-CL3），缓存不是第二份真相 |
| 38 | `nkdist` F-6 | `start_and_join/2` 要求旧进程仍在运行、`join/2` 合并双份状态 | 是可迁移有状态进程的清晰契约（R-M1），但 **S12 不交付**（R-RB5 标「不交付」，ADR-032 D5） |
| 39 | `nkdist` F-7 | README 写 `{nkcluster, …}`、源码注释写 `{nkdist_master, …}`，master 消息名不一致 | 证据不一致，能力矩阵按行为描述；S12 未引入 |
| 40 | `nkdist` F-8 | `{vsn, "master"}` 无固定发布版本；handoff 编码用 `zlib:zip(term_to_binary(…))` | 版本基线须冻结；handoff 版本号（R-RB6 / R-M5）随活进程迁移一并 **S12 不交付**（ADR-032 D5） |
| 41 | `nkdist` F-9 | 无 TCP / listener / 连接分发，是进程分布库 | **不得**列为 TCP 连接 LB 实现（R-N3） |
| 42 | `nkdist` F-10 | `nkdist_admin.erl` 24 KB 管理模块、`nkdist_coverage` 10 s 超时查询 | 管理面体量大；S12 的运维面收敛在 `broker_admin` 8090，不引入第二套管理面 |

**交叉引用**：本表与 §2 能力矩阵的 S12 相关行（节点视图 / 准入闸门 / LB 分发）互补——§2 描述「交付了什么」，本表描述「明确没做什么、以及为什么」。`docs/design/s12-infrastructure-ha-and-lb.md` §3.2 的 R-N1~R-N8 与 §4.5「明确不做」是同一份裁剪边界的需求侧表述，本表是其在交付侧的逐行落地。

---

## 4.26 S12-D 追加（2026-11-19）：跨节点投递对协议面的影响（ADR-034）

ADR-034 的跨节点投递是**节点间的路由选择**，不是新的协议能力：`cross_node_delivery = false`（默认）时数据面与单节点逐字节相同；开启后，非 owner 节点上的 publish/read 被转发到 owner，**线上帧格式、QoS 握手、ACK/NACK 语义都不变**。对逐协议兼容性只有一处可见差异：

### 4.26.1 唯一可见变化：跨节点 `shared` 订阅被拒（ADR-034 D5）

`shared` 语义（多个消费者分摊同一个 offset 流）在 `broker_subscription:claim/4` 里由**节点本地 ETS 发号**。跨节点时两节点各自发号会**静默重复投递**同一 offset，且没有协议层能发现——所以开启跨节点投递后，**非 owner 节点上的 shared 订阅被显式拒绝**，各协议把自己的失败码映射出去：

| 协议 | 触发面 | 客户端看到 |
|---|---|---|
| MQTT 3.1.1 / 5.0 | `$share/<group>/<filter>` SUBSCRIBE 落在非 owner 分区 | SUBACK 失败码 `0x80`（v5 是 reason code，3.1.1 是 failure）；连接保持 |
| NATS | queue group（`SUB <subject> <queue>`）落在非 owner | `-ERR '{cross_node_shared_unsupported,Partition}'`，随后关闭连接（NATS 错误语义） |
| AMQP 0-9-1 | `basic.consume` 到非 owner 队列 | channel error `406 PRECONDITION_FAILED`，text 为 `{cross_node_shared_unsupported,Partition}`；channel 被关闭，connection 仍在（queue 本身仍可声明/查询） |
| 其余前端 | 不使用 `shared` 分发（Kafka/Pulsar 的 group offset 在各自 `kafka_group`/`pulsar_subscriptions`；CoAP/A2A/MCP/ACP/WebRTC 无此模型） | 不受影响 |

**处置**：把该 shared 组的消费者放到 owner 所在节点，或改用 exclusive/failover（这两类跨节点是正确的：一个读者、游标本地）。这是 v1 的**显式边界**，不是降级成「静默允许然后重复投递」——后者才是兼容性事故。

> **2026-11-25 批注（MQ-15）**：上表描述的是 `broker_subscription.cluster_shared_rebalance = false`（默认）时的行为，**现在仍然是默认行为**。开启该 flag 后，分配决策改由 ra 元数据组串行化，跨节点 shared 订阅**被放行**，上表四行的错误码不再出现；此时唯一新错误是 `{shared_rebalance_unavailable, no_meta}`（本节点 ra 元数据组不在跑，此时仍拒绝而非静默重复；组在跑但失多数派是分配命令失败 + `shared_rebalance_no_quorum` 指标）。**帧格式、SUBACK 成功码、QoS 握手、ACK 语义全部不变**——放开的是「是否接受这次 shared join」，不是新的协议面。逐协议的「降级/拒绝」语义与 S12-D 当时一致。运维口径见 `docs/operations.md` §5.4.1。

### 4.26.2 不受影响、也不承诺的面

- **不改任何协议的 QoS 承诺**：QoS1/2 的 ACK 仍代表 owner 的 WAL 已持久化（`replicated_commit` 下仍是多数派）——转发失败时**不 ACK**，与单节点「写失败不 ACK」是同一条规则。
- **QoS0 跨节点广播是尽力而为**：`rpc:cast` 不可达即丢弃、不重试、两端 WAL 都不增长。也就是说**跨节点不承诺 exactly-once**，QoS0 的「至多一次」语义不变。
- **不新增线上能力**：没有新报文、新属性、新 capability 广告；`shared_subscription_available` 等既有能力位不因这个开关变化（是否可共享取决于订阅落在哪个节点，是部署事实，不是 broker 能力）。

---

### 4.25 兼容性整改（2026-11-17）：按 `docs/compatibility/` 需求对齐协议标准

> 输入是 `docs/compatibility/` 六份文档点名的、**标准违反类**缺口（协议 MUST 被静默丢弃、线协议编码错误、未知方法被静默吞掉）。可选扩展（topic alias 实现、0-RTT、permessage-deflate、JetStream 等）不在本次范围；语义/架构类里程碑（RQ-01 消费锚点、RQ-02 durable 拓扑、RQ-06 vhost、MQTT-SN DTLS、QUIC 流信用）维持各自路线图，本节不重复。

**MQTT（共享 `mqtt_conn_fsm`，TCP/WS/QUIC 三条入口同享）**

1. **Subscription Identifier 投递**（原 MQ-01）：SUBSCRIBE 的 id 按 filter 保存、随 blob v3 跨重连保留，出站 PUBLISH 携带全部匹配订阅的 identifier；UNSUBSCRIBE 清除。客户端 PUBLISH 带 id = 0x82 断连。
2. **Will Delay**（原 MQ-02）：`will_delay_interval` 生效，停靠 `mqtt_will_server`（新模块），延迟 = min(delay, session expiry)，重连取消；**takeover 不再发布 Will**（原实现违反 §3.1.2.5，测试 `will_is_published_on_takeover` 已改为断言标准行为）。
3. **SUBSCRIBE 选项**（原 MQ-03）：No Local / Retain As Published / Retain Handling 全部生效并跨重连保留；共享订阅 + No Local = 0x82；RH=3 = 畸形断连。
4. 入站 PUBLISH 携带 `topic_alias` = 0x94 断连（本端宣告 0）。此条为 2026-11-17 的默认姿态；MQ-04 之后仍以 0 为默认，配置 `mqtt_topic_alias_maximum` >0 时改为启用 Topic Alias（详见 §4.2「S2.5 追加」的 topic_alias 条目；出站别名另受客户端 CONNECT 的 `topic_alias_maximum` 约束）。

**AMQP 0-9-1（`broker_proto_amqp`）**

1. **`connection.close` 编码**（原 RQ-20）：reply-code 用 short（认证失败 403），补齐 class-id/method-id——amqp091-go 此前无法解码拒绝帧，现在得到可读的 403 异常。
2. **字段表全类型 + 不再错位**（原 RQ-04）：`t b B s u I i l f d D S x A T F V` 全部按精确长度解析；未知类型字节 = 连接 503（帧守卫捕获，带日志）；整数回写按范围选 `$I`/`$l`，不再 badarg。
3. **mandatory → basic.return**（原 RQ-05）：312 NO_ROUTE 带原内容；`immediate` = 通道 540。
4. **publisher confirm**（原 RQ-07）：`confirm.select` → `select-ok`，fsync 成功逐条 `basic.ack`、失败 `basic.nack`。
5. **事务 publish/ack 缓冲**（原 RQ-08）：`tx.select/commit/rollback` 已实现；commit 前发布不可见、确认不完成，rollback 丢弃，confirm/tx 互斥。跨队列非原子边界见 §4.7。
6. **错误可见**（原 RQ-19）：未知 method 540/503（带 class/method id）、未知 delivery-tag ack = 406、未知 consumer tag cancel = 404、queue.unbind 缺绑定 404。
7. **recover + redelivered**（原 RQ-10/RQ-11）：recover 重投全部未 ack；nack(requeue)/recover 后的重投 redelivered=1（真实客户端 `amqp-nack-requeue` 已观察到 `redelivered:true`）。
8. **basic properties 往返**（原 RQ-03）：全量属性经 `proto_meta` 回写投递帧。
9. **capabilities 宣告**（原 RQ-21）：只列 `publisher_confirms` / `basic.nack` / `authentication_failure_close`；未实现的键不存在（不宣称）。
10. `basic.get` 维持 get-empty（RQ-09 被 RQ-01 的消费锚点语义阻塞，原因写入 §4.7 已知限制 2）。

**测试基线（整改后）**

| 套件 | 整改前 | 整改后 |
|---|---|---|
| `mqtt_frame_SUITE` | 31 | 31 |
| `mqtt_conn_SUITE` | 70 | **81**（+11：sub-id×2、RH=1、RH=2、no-local、RAP、RH=3、0x82×2、will-delay×2；takeover 用例改断言标准行为；blob v3） |
| 其余 MQTT 套件（listener/tls/backpressure/transport） | 26 | 26 |
| WS + S1 集成 | 33 | 33 |
| MQTT-SN 三套件 | 84 | **90**（+6：Will Delay ×6，2026-11-20 追加；本表其余为 2026-11-17 整改当时事实） |
| `amqp_codec_SUITE` | 15 | 15 |
| `amqp_conn_SUITE` | 17 | **64**（+47：S7/整改/S12-B 兼容补测、ACL、持久化 purge、租户隔离、删除/重建 fencing 与 basic.get 线格式回归，见上） |
| amqp091-go 真实客户端 | 13/13（拒绝帧当时无法被客户端解码的场景未覆盖） | **15/15**（新增 backlog 与 purge-counts；`basic.get-ok` 按标准字段顺序编码） |

配套文件：`apps/broker_proto_mqtt/src/mqtt_will_server.erl`（新增）、`apps/broker_proto_mqtt/src/{mqtt_frame,mqtt_conn_fsm,broker_proto_mqtt_sup}.erl`、`apps/broker_proto_amqp/src/{amqp_codec,amqp_conn}.erl`、`test/protocol-compatibility/amqp/amqp_broker_boot.erl`（身份表与 CT 套件对齐，空表会拒绝一切凭据）。

**M1 追加（2026-11-17 同日第二批，边界项推进）**：RQ-01 落地——`broker_subscription:join/7` 新增 `anchor => earliest` 实体诞生锚选项（AMQP 消费组与 basic.get 使用），消费者加入前的积压按入队顺序可读（真实客户端 `amqp-backlog-before-consume`：100 条先发后收、顺序一致）；RQ-09 随之解锁（basic.get 真实读积压，空队列回 get-empty）。同时修复两个适配器（amqp/nats）`read_offsets` 反序 fold 造成的多消息批量投递倒序的既有缺陷。CT：subscription 55（+2 anchor 用例）、amqp_conn 33（+2）、真实客户端 14/14（+1）。锚点实现细节：日志偏移 1-based，earliest 锚为 1；组游标随 `.subs` 的 anchor 字段重启恢复。

**M2 追加（2026-11-17 第三批，边界项推进）**：MQTT-SN DTLS 落地（SN-01）——listener `transport => dtls`（PSK-only，克隆 CoAP S11-C 的串行 acceptor 模式），身份即用户名、经 `broker_security:mqttsn_psk_for_identity/1`（KDF 标签 `unifiedmq-mqttsn-psk`）解析 principal/tenant；unknown identity 与握手失败不可区分（防枚举）。CT：`mqtt_sn_dtls_SUITE` 6/6（握手+CONNACK、QoS1 往返、租户隔离、防枚举、无 users 拒启、明文共存），SN 全量 90/90，明文真实客户端 10/10。第三方 DTLS 证据不可得（mqtt-sn-tools 无 DTLS），证据为仓内 CT；文档见 `docs/security.md` §12.8 与 §4.11。

**M3 追加（2026-11-18 第四批，边界项推进）**：JetStream MVP 落地（NATS-JS-001~003 最小切片，范围与边界见 §4.6 JetStream 小节）——`nats_jetstream.erl` 订阅 `$JS/API/#` 与 `$JS/ACK/#` 内部主题（复用通用路由零改动），流数据落 `js/<stream>` 目的地、每流 seq 计数器与消费者 refs/游标随 term 文件持久化恢复；Pull consumer 是单成员 shared 组，DeliverPolicy `all` 复用 M1 的 `anchor => earliest`。CT：`nats_jetstream_SUITE` 9/9、`nats_conn_SUITE` 回归 20/20、真实 nats.go 14/14（+3）。**测试暴露并修复的三个真实服务端缺陷**：(1) ack 分支把 gen_server 返回形状 `{noreply, _}` 直接写进了进程状态，首个 `+ACK` 之后所有 `{managed, _}` 调用落入 catch-all 回 `{error, unsupported}`，连接进程随之崩溃（暴露为 fetch 用例 socket closed）；(2) ack 主题被点号化后传给按 `/` 切分的 `ack_tokens`，**所有 `+ACK`/`-NAK` 一直被静默丢弃**（fetch_ack 用例因「已投递未 ack 的 offset 不再被 claim」而假绿，靠重启恢复用例暴露）；(3) `fetch_serve` 的 fold 丢弃 `fetch_deliver` 的状态返回，投递登记的 refs 从未进入进程状态，ack/NAK 永远查不到 seq→offset 映射。另修正测试客户端两处契约错误：`pub/4` 曾丢失 PING 发送（等待服务端根本不会发的 PONG）、`recv_msg` 的 stash 弹出与 socket 读取返回形状不一致。

**整改中明确不改的行为（按文档口径是设计选择，不是缺陷）**：QoS 2 跨崩溃至少一次（MQ-08）、共享订阅单节点（MQ-15）、QoS 0 睡眠丢弃（SN）、`ce-` 前缀与 CloudEvents 百分号编码的既有决策（NATS/Kafka/Pulsar 文档已标注为内部约定）。（2026-11-22：MQ-16 MQTT 3.1 已落地，原「MQTT 3.1 拒绝」不再是设计选择——3.1 CONNECT 现被接受，见 §4.6 与 `docs/mqtt-feature-comparison.md`。）

---

## 4.27 S13-A 追加（2026-12-05）：SL651-2014 水文遥测前端（ADR-039）

> 本节记录第一个**行业遥测协议前端**的边界与实现口径（模板）。后续 HJ 212-2017、DL/T 376.1、DL/T 645-2007(TCP)、JT/T 808、JT/T 1078 复用同一骨架，见总控计划 `docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`。

### 4.27.1 线格式与编码

- **HEX 模式**：`SOH 7E 7E | 中心站1 | 遥测站5 | 密码2 | 功能码1 | 标识及长度2 | STX/SYN | [M3 3 字节] | 正文L | 结束符1 | CRC16 2`。
- **ASCII 模式**：同样的字段，每字节两字符十六进制，单字节 `SOH 0x01`；CRC 覆盖原始 ASCII 字节。
- **标识及长度**：高 4 位方向（上行 `0`/下行 `8`），低 12 位**正文长度**；`STX 02` = M1/M2/M4，`SYN 16` = M3（后跟总包数 12 位 + 包序号 12 位 = 3 字节）。
- **结束符**：ETX `03` / ETB `17` / EOT `04` / ACK `06` / NAK `15` / ENQ `05` / ESC `1B`；未知结束符拒绝。
- **CRC16**：MODBUS（init `0xFFFF`、poly `0xA001`），覆盖除末 2 字节外整帧，大端。
- 结论以参考仓库**解码器/规范**为准：`FrameEncoderImpl` 把测站地址写在中心站之前与解码器相反，本实现**中心站 1 字节在前**。

### 4.27.2 连接、分帧与重组

- `sl651_listener`（ranch_protocol）+ `sl651_conn`：每连接一个进程，`ranch:handshake/1` 取 socket 后 `{active, once}` 循环；超出 `idle_timeout_ms` 主动关连接。
- `sl651_frame:push/3`：粘包一拆多、拆包续接、噪声重同步；**CRC 通过才前进**，坏帧丢弃一字节后重扫；头部声称的长度超 `max_frame_bytes` 立即报错；缓冲超 `max_buffer_bytes` 报错并关连接。
- `sl651_reassembly`：纯函数、有界 M3 重组，键 `{中心站,遥测站,功能码}`，按包序号存正文，ETB 继续、ETX 收齐拼接、缺包返回缺失包号；上限 `max_multipart_packets` / `max_multipart_bytes`。

### 4.27.3 发布与确认

- **只发布上行**：ETX 完整报直接发布；M3 重组完成才发布（正文替换为拼接结果）；`direction => down` 忽略。
- destination = `sl651/<station-hex>/<function-hex>`（前缀可配 `destination_prefix`）；`payload` = 原始正文，`payload_encoding => binary`，`persistence => durable`，`reliability => broker_queue:reliability()`；`proto_meta` 含 `client/station/function/function_name/direction/transmission/packet/end_of_text`，**不含密码**。
- publish 缝隙与 `coap_resource.erl` **完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。未新造任何订阅/游标机制。
- 确认帧由 `sl651_codec:confirm/2` 纯函数构造，连接进程只负责 IO：ETB → ACK；完整 ETX → EOT（`confirm_uplink` 可关）；M3 缺包 → NAK。这是协议级确认，不推进内核游标，也不是 QoS ACK。

### 4.27.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**（`sl651_app_SUITE:disabled_starts_with_no_children` 钉住）。
- 2 字节密码是明文、可重放、无绑定，**不是可证明身份**；`broker_security.require_auth` 命名 `sl651` 时本 app **拒绝启动**（`{error, {require_auth_unsupported, sl651}}`），其它协议名不影响本 app。
- 明文 TCP、无 ACL 身份；需要身份时在网关层做，不在这个协议里假装有。

### 4.27.5 已知限制（与 ADR-039 D7 对齐）

- **仅上行**：下行/M4 查询/控制未做。
- **不做业务解析**：元素字典、告警、单位换算在平台侧；`payload` 是原始正文。
- **M3 重组是单连接内状态**：跨连接/跨节点不共享。
- **坏帧与伪起始符不可区分**：坏帧丢弃后从下一起始符重扫。
- **第三方实现证据（2026-12-07，双向互认）**：`test/protocol-compatibility/s13/thirdparty/sl651-go/` 引入真实公开 Go 库 `github.com/comger/sl651`（钉死提交 `a20a6ae8`，编解码在其 `internal/sl651` 包，README 声明 MIT 但**无 LICENSE 文件**，故按提交号 clone 驱动、不 vendor/不重分发）。该库 (a) 用它自己的 `Parse` 解我们已提交的 golden `timing_etx` 上行帧，station/function/body 与我们 `sl651_codec` 完全一致（`3031323334`/`0x32`/`010203`）；(b) 用它自己的 `BuildMessage` 造一条真实终端→中心 `0x31` 定时报帧，被 `sl651_codec` + 真实监听器逐字节接受、发布到 `sl651/3031323334/31`（`s13_e2e_conformance_SUITE:sl651_thirdparty_go` 进回归门禁）。因库把真实时刻 + 随机流水号写进不透明 body，逐字节输出每次不同，`run.sh` 只 diff 确定性字段 + 固定 golden 解码，CT 钉一份抓取样本。仍是帧编解码器而非完整第三方终端 SDK 会话，只覆盖上行报方向；不替换仓内 CT（真实 TCP socket、真实 WAL、真实订阅投递）。

### 4.27.6 证据路径

`apps/broker_proto_sl651/test/` 六个 CT 套件：

| 套件 | 例数 | 覆盖 |
|---|---|---|
| `sl651_app_SUITE` | 4 | 出厂零子进程、`enabled` 起 listener、`require_auth` 外科式门控 |
| `sl651_codec_SUITE` | 11 | CRC 已知向量、HEX/ASCII 解码、M3 包信息、坏 CRC/未知起始/未知结束、编码往返、确认帧逐字节 |
| `sl651_frame_SUITE` | 5 | 粘包、拆包、噪声重同步、超长帧、缓冲超限 |
| `sl651_reassembly_SUITE` | 6 | ETB 继续、乱序完成、缺包报告、重复包不重复计数、上限拒绝、完成后清理 |
| `sl651_publish_SUITE` | 3 | destination 映射、真实 WAL 追加 + 实时订阅投递、proto_meta 不含密码 |
| `sl651_listener_SUITE` | 5 | 真实 TCP：单报发布+EOT、M3 两包重组+ACK/EOT、坏 CRC 后连接存活、ASCII 发布、空闲超时关连接 |

---

## 4.28 S13-B 追加（2026-12-06）：HJ 212-2017 污染源在线监控前端（ADR-040）

> 本节记录**第二个行业遥测协议前端**（总控计划 P1）的边界与实现口径，沿用 §4.27 已签认的模板骨架（独立 app、自写纯函数编解码、同一条 publish 缝隙、出厂零 socket、明文凭据不是身份）。

### 4.28.1 线格式与编码

- **帧**：`"##" | 数据段长度4（十进制，左补零） | 数据段 L | CRC4（大写十六进制） | CR LF`；长度是**数据段 ASCII 字节数**（UTF-8 中文按字节计）。
- **数据段**：`QN=..;ST=..;CN=..;PW=..;MN=..;Flag=..;[PNUM=..;PNO=..;]CP=&&..&&`。
- **数据区**：`字段=值`，不同项目 `;`、同一项目多分类值 `,`，`&&` 包围；解析成有序 `[{Key,Value}]`，保留顺序与重复键。
- **Flag 位**：`A=1`（应答）、`D=2`（带 `PNUM/PNO`）、`V0=4`（2017 版，0=2005）；`version` 由 `band 4` 决定。
- **CRC16/IBM（HJ 212-2017 附录 A）**：init `0xFFFF`、poly `0xA001`，覆盖**整个数据段**，写出完整 16 位的 4 位大写十六进制（左补零）。**注意**：附录 A 明确是 `crc_reg = (crc_reg >> 8) ^ byte`——把字节异或进寄存器**高**字节，**不是**标准 Modbus 的 `crc ^= byte`（异或进低字节）。
- 规范正文示例**与算法自洽**：示例数据段 `QN=20160801085857223;ST=32;CN=1062;PW=100000;MN=010000A8900016F000169DC0;Flag=5;CP=&&RtdInterval=30&&` 按 `(crc>>8)^byte` 算出 `1C80`，与示例帧 CRC 字段 `1C80` 一致。**此前**本实现误用标准 Modbus、`crc16_known_vector` 误钉 `16#4B37`、并把标准示例判为「勘误」——真实第三方实现（`test/protocol-compatibility/s13/thirdparty/hj212-go/`）暴露该错误后已修正：`crc16(标准示例段) = 16#1C80`，全部 `?UPLOAD`/`?NOACK`/`?MULTI`/`?EMPTY`/`?RESP` 的 CRC 重算。（标准正文有一处把示例 CRC 写成 `1C08` 的笔误，但帧内实际字节 `1C80` 与算法一致。）

### 4.28.2 连接与分帧

- `hj212_listener`（ranch_protocol）+ `hj212_conn`：每连接一个进程，`ranch:handshake/1` 取 socket 后 `{active, once}` 循环；超出 `idle_timeout_ms` 主动关连接。
- `hj212_frame:push/3,4`：粘包一拆多、拆包续接、噪声重同步；**CRC 通过才前进**，坏帧丢弃一字节后重扫；头部声称长度超 `max_frame_bytes` 立即 `frame_too_large`；缓冲超 `max_buffer_bytes` 报 `buffer_too_large`。
- **不做字节级重组**：`D` 位只标记记录分组，附录 C.49/C.50 每包都是完整数据记录，因此**每帧独立解码、独立发布**；`PNUM/PNO` 进 meta，排序在平台侧。

### 4.28.3 发布与应答

- destination = `hj212/<MN>/<CN>`（前缀可配 `destination_prefix`）；`payload` = **原始数据段**（不含 `##`/长度/CRC/CRLF），`payload_encoding => binary`，`persistence => durable`，`reliability => broker_queue:reliability()`；`proto_meta` 含 `client/qn/st/cn/mn/flag/flags/pnum/pno/data_time/crc/segment_length`，**不含 `pw`**。
- publish 缝隙与 `coap_resource.erl` **完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。未新造任何订阅/游标机制。
- `CN=9014` 数据应答由 `hj212_codec:response/1` 纯函数构造（复用 `encode/1`，长度与 CRC 自动重算），连接进程只负责 IO；`A` 位置位且命令非 `9011-9014` 时回 `CN=9014;Flag=4;CP=&&&&`，回显 `QN/ST/PW/MN`；缺身份字段或应答类命令 `ignore`（防应答环）。这是协议级应答，不推进内核游标，也不是 QoS ACK。

### 4.28.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**（`hj212_app_SUITE:disabled_starts_with_no_children` 钉住）。
- `PW` 是明文、可重放、无绑定的访问口令，**不是可证明身份**；`broker_security.require_auth` 命名 `hj212` 时本 app **拒绝启动**（`{error, {require_auth_unsupported, hj212}}`），其它协议名不影响本 app。
- 明文 TCP、无 ACL 身份；需要身份时在网关层做。

### 4.28.5 已知限制（与 ADR-040 D7 对齐）

- **仅上行**：下行命令与业务解析未做；`payload` 是原始数据段。
- **不做字节级重组**：`PNUM/PNO` 仅进 meta，broker 内不重排，排序在平台侧。
- **坏帧与伪 `##` 不可区分**：坏帧丢弃后从下一 `##` 重扫。
- **规范示例 CRC 有勘误**：以算法自洽向量为准。
- **第三方实现证据（2026-12-07）**：真实公开 Go 库 `github.com/flash520/hj212` v0.0.6 参与取证（`test/protocol-compatibility/s13/thirdparty/hj212-go/`）——它编码的真实 `CN=2011` 上行帧被我方 codec + 真实监听器逐字节接受，且它自己的解码器/`CRCCheckout` 校验我方 `CN=9014` 应答 `crc_ok=true`（**双向**）；正是这条证据暴露并促成了 `hj212_codec:crc16/1` 的 CRC 修正（见 §4.28.1）。**2026-12-07 追加（持久连接多帧会话）**：同目录 `run_session.sh` 起一个只开 HJ212 前端的临时真实节点，让该库在**同一条** TCP 连接上发 3 条上行（QN 递增），逐条用其自己的 `Header.Decode` + `CRCCheckout` 解我方 `CN=9014`、断言 `qn/st/mn` 回显该请求且 `crc_ok=true`，转录 diff 已提交的 `session.json`——补的是单帧测不到的**连接复用 + 逐帧 ack 关联**。**边界**：socket 循环是一层薄驱动、协议编解码归第三方库，**不是**打包终端 SDK，不覆盖断线重连/登录状态机，故整体仍**不关闭**「完整第三方终端会话」项；运行中还发现该库 `CRCCheckout` 的 `[]byte` 分支写成 `for bb := range msg.([]byte)`（range 得到下标而非字节值）导致该分支算错 CRC，本 harness 统一传 `string` 并如实记录（第三方库亦需交叉验证）。

### 4.28.6 证据路径

`apps/broker_proto_hj212/test/` 五个 CT 套件（共 36 例）：

| 套件 | 例数 | 覆盖 |
|---|---|---|
| `hj212_app_SUITE` | 4 | 出厂零子进程、`enabled` 起 listener、`require_auth` 外科式门控 |
| `hj212_codec_SUITE` | 16 | CRC 已知向量、逐字节线格式、数据区 `;`/`,` 展开、空 CP、PNUM/PNO、坏 CRC/坏头/非数字长度、编码往返、`9014` 应答逐字节、UTF-8 字节长度 |
| `hj212_frame_SUITE` | 7 | 粘包、拆包、噪声重同步、坏 CRC 后保留下帧、部分长度 `more`、超长帧、缓冲超限 |
| `hj212_publish_SUITE` | 3 | destination 映射、真实 WAL 追加 + 实时订阅投递、proto_meta 不含 PW |
| `hj212_listener_SUITE` | 6 | 真实 TCP：单报发布+`9014` 应答、无 A 位不应答、坏 CRC 后连接存活、PNUM/PNO 发布、空 CP 发布、空闲超时关连接 |

---

## 4.29 S13 追加（2026-12-06）：DL/T 376.1 用电信息采集前端（ADR-041）

> 本节记录**第三个行业遥测协议前端**（总控计划 P2）的边界与实现口径，沿用 §4.27 已签认的模板骨架。与 HJ 212 的文本帧对位，本例是**二进制定界帧 + 算术和校验**，且**不做协议确认**。

### 4.29.1 线格式与编码

- **帧**：`68 | L0 L1 L0 L1 | 68 | Control(1) | A1(2 BE) | A2(2 BE) | A3(1) | UserData(FLen-6) | CS(1) | 16`。
- **长度域**：4 字节 = 两组**相同**的 2 字节小端值 `L16 = L0 + (L1 bsl 8)`；`FLen = L16 bsr 2`；低 2 位 `length_flags = L16 band 3`；`UserDataLen = FLen - 6`；`Total = FLen + 8`。
- **地址域**：`A1`(2 BE) + `A2`(2 BE) + `A3`(1) = 5 字节；`address = <<A1:16, A2:16, A3:8>>`。
- **用户数据**：首两字节按结构位置读作 `afn`/`seq`，其余为不透明正文。
- **校验和**：`CS = (Control + Σ(地址 5 字节) + Σ(UserData)) band 255`（覆盖控制域到用户数据末）。
- 真实样例（go3761 `datagramFromBaidu`）：`68 F6 00 F6 00 68 A8 03 61 D7 22 22 <55B> 53 16`，总 69 字节，`L16=246`、`FLen=61`、`UserDataLen=55`、`CS=0x53`，逐字节钉死。

### 4.29.2 连接与分帧

- `dlt376_listener`（ranch_protocol）+ `dlt376_conn`：每连接一个进程，`ranch:handshake/1` 取 socket 后 `{active, once}` 循环；超出 `idle_timeout_ms` 主动关连接。
- `dlt376_frame:push/3,4`：粘包一拆多、拆包续接、噪声重同步；**校验和通过且帧尾为 `16` 才前进**，坏帧丢弃一字节后重扫；头部声称长度超 `max_frame_bytes`（16391）立即 `frame_too_large`；缓冲超 `max_buffer_bytes`（65536）报 `buffer_too_large`。
- **逐帧独立发布**，不做跨帧关联。

### 4.29.3 发布与协议确认

- destination = `dlt376/<addr-hex>`（5 字节地址大写十六进制；前缀可配 `destination_prefix`）；`payload` = **原始 `userData`**（不含帧头/长度/地址/校验/帧尾），`payload_encoding => binary`，`persistence => durable`，`reliability => broker_queue:reliability()`；`proto_meta` 含 `control/a1/a2/a3/address/afn/seq/length/length_flags/checksum`。
- publish 缝隙与 `coap_resource.erl` **完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。未新造任何订阅/游标机制。
- **不回任何字节**：DL/T 376.1 的确认属 AFN 应用层交互，超出「上行落地」范围（ADR-041 D4）。终端若要求应用层确认，需平台侧另行实现。

### 4.29.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**（`dlt376_app_SUITE:disabled_starts_with_no_children` 钉住）。
- 5 字节地址是终端**标识**，不是可证明的秘密；`broker_security.require_auth` 命名 `dlt376` 时本 app **拒绝启动**（`{error, {require_auth_unsupported, dlt376}}`），其它协议名不影响本 app。
- 明文 TCP、无 ACL 身份；需要身份时在网关层做。

### 4.29.5 已知限制（与 ADR-041 对齐）

- **仅上行**：下行命令与 AFN 业务解析未做；`payload` 是原始 `userData`。
- **不做协议确认**：这是与 SL651（EOT/ACK）、HJ 212（CN=9014）的关键差异。
- **坏帧与伪 `68` 不可区分**：坏帧丢弃后从下一 `68` 重扫。
- **长度域解释**以 `go3761` 源码与真实样例为准；遇终端变体需以实际抓包复核。
- **第三方实现证据（2026-12-07，独立、双向）**：`test/protocol-compatibility/s13/thirdparty/dlt376-java/` 引入真实公开 Java 库 `github.com/turtlerrrrr/protocol376.1`（钉死提交 `fab6207f`，Maven 工程、**无 LICENSE 文件**，故按提交号 clone 编译驱动、不 vendor/不重分发；父 POM 未发布、用 `javac` + Maven Central 依赖编译未改源码）。该库 (a) 用它自己的 `encode` 造出真实终端→主站多 AFN 帧（Confirm/Deny（AFN 0）、login/logout（AFN 2）、terminalTime（AFN 12）），五帧全部被 `dlt376_codec` + 真实监听器逐字节接受、`encode/1` 逐字节回环、发布到 `dlt376/341278562C`（`s13_e2e_conformance_SUITE:dlt376_thirdparty_java` 回放 Confirm 帧进回归门禁）；(b) 用它自己的 `decode` 把 AFN 0/2 的简单帧解回来，command/地址与我们对同一线上字节的解码一致。它是**独立**于 `go3761`（我们 codec 的建模参考）的另一实现。注意库按**低字节在前**渲染 A1/A2（逻辑地址 `12345678` → 线上 `34 12 78 56`），我们的前端发布**原始地址字节**（`dlt376/341278562C`），两边在线上字节层一致。仍是帧编解码器而非完整第三方终端 SDK 会话；`terminalTime` 的库内解码不完整已如实记录。

### 4.29.6 证据路径

`apps/broker_proto_dlt376/test/` 五个 CT 套件（共 30 例）：

| 套件 | 例数 | 覆盖 |
|---|---|---|
| `dlt376_app_SUITE` | 4 | 出厂零子进程、`enabled` 起 listener、`require_auth` 外科式门控 |
| `dlt376_codec_SUITE` | 12 | 算术校验已知和、合成向量（flags 0/2）、真实样例帧逐字节、截断 `more`、坏头/坏二头/坏长度/坏尾/坏校验、编码匹配与往返 |
| `dlt376_frame_SUITE` | 7 | 粘包、拆包、噪声重同步、坏校验后保留下帧、部分头 `more`、超长帧、缓冲超限 |
| `dlt376_publish_SUITE` | 3 | destination 映射、真实 WAL 追加 + 实时订阅投递、proto_meta 字段 |
| `dlt376_listener_SUITE` | 4 | 真实 TCP：单帧发布、一次发送两帧都发布、坏校验后连接存活且好帧落地、空闲超时关连接 |

---

## 4.30 S13 追加（2026-12-06）：DL/T 645-2007 电能表前端（仅 TCP，ADR-042）

> 本节记录**第四个行业遥测协议前端**（总控计划 P3）的边界与实现口径，沿用 §4.27 已签认的模板骨架。与 376.1 同为二进制定界，但数据域带 `+0x33` 转义、地址是 6 字节 BCD 且低字节先发、可选 `FE` 前导；**仅 TCP**，串口 RTU 主/从全部排除。

### 4.30.1 线格式与编码

- **帧**：`[前导 FE*] | 68 | Addr(6) | 68 | Control(1) | DataLen(1) | Data(DataLen, 每字节 +0x33) | CS(1) | 16`。
- **前导**：可选 `FE` 串（参考上限 4），**不进校验和**。
- **地址**：6 字节 BCD，低字节先发；`addr_bcd = reverse(addr)` 为显示序，用于 destination。
- **数据域**：线上每字节 `+0x33`；解码每字节 `-0x33` 得到应用字节（发布载荷）。
- **控制码**：不解析业务语义，结构位 `func_code = Control band 0x7F`、`is_response = (Control band 0x80) =/= 0`、`abnormal = (Control band 0xC0) =:= 0xC0` 进 meta。
- **校验和**：`CS = (68 至编码数据末) band 255`，覆盖地址、第二 `68`、控制、长度与编码数据；**不含前导**。
- 真实向量逐字节钉死：READ_DATA `6812107856341268110433333333E716`（CS `0xE7`）、READ_ADDR `68060504030201681300F816`（CS `0xF8`）、RESPONSE `6812107856341268910833333333AB8967454B16`（CS `0x4B`）、`FE×4` 前导变体。

### 4.30.2 连接与分帧

- `dlt645_listener`（ranch_protocol）+ `dlt645_conn`：每连接一个进程，`ranch:handshake/1` 取 socket 后 `{active, once}` 循环；超出 `idle_timeout_ms` 主动关连接。
- `dlt645_frame:push/3,4`：粘包一拆多、拆包续接、噪声/`FE` 前导重同步；**校验和通过且帧尾为 `16` 才前进**，坏帧丢弃一字节后重扫；头部声称长度超 `max_frame_bytes`（267）立即 `frame_too_large`；缓冲超 `max_buffer_bytes`（65536）报 `buffer_too_large`。
- **逐帧独立发布**，不做跨帧关联。

### 4.30.3 发布与应答

- destination = `dlt645/<addr-bcd-hex>`（显示序 6 字节地址大写十六进制；前缀可配 `destination_prefix`）；`payload` = **解码后的数据域**（每字节已 `-0x33`），`payload_encoding => binary`，`persistence => durable`，`reliability => broker_queue:reliability()`；`proto_meta` 含 `addr/addr_bcd/control/func_code/is_response/abnormal/data_len/checksum/preamble_len`。
- publish 缝隙与 `coap_resource.erl` **完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **不回任何字节**：DL/T 645 是主从问答，本前端取「上行落地」单侧——不充当主站发请求，也不充当电表回响应（ADR-042 D4）。

### 4.30.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**（`dlt645_app_SUITE:disabled_starts_with_no_children` 钉住）。
- 6 字节地址是电表**标识**，不是可证明的秘密；`broker_security.require_auth` 命名 `dlt645` 时本 app **拒绝启动**（`{error, {require_auth_unsupported, dlt645}}`），其它协议名不影响本 app。
- 明文 TCP、无 ACL 身份；需要身份时在网关层做。

### 4.30.5 已知限制（与 ADR-042 对齐）

- **仅 TCP**：串口 RTU 主/从全部排除。
- **仅上行**：不充当主站、不回响应；主从问答的协议侧留给平台。
- **坏帧与伪 `68` 不可区分**：坏帧丢弃后从下一 `68` 重扫。
- **流式路径不保留前导计数**：前导 `FE` 被帧层跳过。
- **第三方实现证据（2026-12-07，部分收窄，且方向正确）**：`test/protocol-compatibility/s13/thirdparty/dlt645-py/` 引入真实公开 Python 库 `dlt645` v3.2.0（Apache-2.0），站在**电表（从站）侧**产出真实 `0x91`「读数据」响应帧——正是本前端**收数侧**收到的方向。该库 (a) 逐字节复现我们已提交的 golden `read_response`、(b) 产出另一条真实表响应 `68060504030201689104674533338c16`（表 `010203040506` → 数据 `34120000`）被 `dlt645_codec` + 真实监听器逐字节接受、发布到 `dlt645/010203040506`（`s13_e2e_conformance_SUITE:dlt645_thirdparty_py` 进回归门禁），且 (c) 用它自己的 `DLT645Protocol.deserialize` 独立解我们的 golden 帧（control/addr/data 与我们一致）。这不同于「主站侧公开库发请求」的错方向取证——本证据是**表计从站侧**编码/解码。仍是帧编解码器而非完整第三方表计 SDK 会话，只覆盖电表响应上行一条链路；不替换仓内 CT（真实 TCP socket、真实 WAL、真实订阅投递）。

### 4.30.6 证据路径

`apps/broker_proto_dlt645/test/` 五个 CT 套件（共 32 例）：

| 套件 | 例数 | 覆盖 |
|---|---|---|
| `dlt645_app_SUITE` | 4 | 出厂零子进程、`enabled` 起 listener、`require_auth` 外科式门控 |
| `dlt645_codec_SUITE` | 13 | 算术校验已知和、`+0x33` 往返、READ_DATA/READ_ADDR/RESPONSE 三组向量、`FE×4` 前导、截断 `more`、坏头/坏二头/坏校验、编码匹配与往返 |
| `dlt645_frame_SUITE` | 8 | 粘包、拆包、噪声、`FE` 前导、坏校验后保留下帧、部分头 `more`、超长帧、缓冲超限 |
| `dlt645_publish_SUITE` | 3 | destination 映射、真实 WAL 追加 + 实时订阅投递、proto_meta 字段 |
| `dlt645_listener_SUITE` | 4 | 真实 TCP：单帧发布、一次发送两帧都发布、坏校验后连接存活且好帧落地、空闲超时关连接 |

## 4.31 S13 追加（2026-12-06）：JT/T 808 车联网前端（ADR-043）

> 本节记录**第五个行业遥测协议前端**（总控计划 P4）的边界与实现口径，沿用 §4.27 已签认的模板骨架。线格式有三个独特点：`0x7E` 定界 + 转义（正文 `7D`/`7E` 转义为 `7D 01`/`7D 02`，裸 `7E` 只在边界）、XOR 校验（从消息 ID 到消息体末逐字节异或）、分包（`{手机号,消息ID,流水号}` + 4 字节分包项重组）。**仅 TCP 服务端、仅上行落地**。

### 4.31.1 线格式与编码

- **帧**：`7E | MsgID(2 BE) | BodyAttr(2 BE) | [Version(1)=0x01 | Phone(10 BCD)] 或 Phone(6 BCD) | Seq(2 BE) | [PkgTotal(2 BE) | PkgSeq(2 BE)] | Body(BodyLen) | CS(1) | 7E`。
- **转义**：线上正文 `7D 01`→`7D`、`7D 02`→`7E`；解码先还原转义，再校验。
- **BodyAttr**：低 10 位（`0x03FF`）= BodyLen；bit13（`0x2000`）= 分包；bit14（`0x4000`）= 2019 版；bit10（`0x0400`）= RSA 加密（本前端不解密，仅标记）。
- **XOR 校验**：CS = 从 MsgID 到消息体末逐字节异或，不含首尾 `7E` 与 CS 自身。
- **头长（不含 CS、不含首尾 `7E`）**：2013 不分包 12、2013 分包 16、2019 不分包 17、2019 分包 21；分包项 = **4 字节**（总包数+包序号，**无** pkg id）。与参考 `MSG_MIN_LEN*`（含首尾 `7E`：15/19/20/24）逐一对齐。
- **手机号**：6 字节（2011/2013）或 10 字节（2019）BCD，是终端标识不是秘密。
- 真实向量逐字节钉死：2013 定位 `7E0200000E013912345678000100000000000000000000000000003D7E`（CS `0x3D`）、2013 通用应答 `7E00010004013912345678000200010001377E`（CS `0x37`）、2013 分包片 `7E0200200701391234567800010002000100000000000000177E`（pkg `0002 0001`，CS `0x17`）与 `…00020002…147E`（CS `0x14`）、2019 定位 `7E0200400E010860123456789012345600010000000000000000000000000000CC7E`（version `01`、10 字节 phone，CS `0xCC`）。

### 4.31.2 连接与分帧

- `jt808_listener`（ranch_protocol）+ `jt808_conn`：每连接一个进程，`ranch:handshake/1` 取 socket 后 `{active, once}` 循环；超出 `idle_timeout_ms` 主动关连接。
- `jt808_frame:push/3,4`：粘包一拆多、拆包续接、噪声重同步；候选 = `0x7E … 下一 0x7E`，**转义还原 + XOR 通过 + 实长=期望长 才前进**，坏候选帧丢一字节重扫；孤立 `0x7E` 超过 `max_frame_bytes`（8192）即丢弃，缓冲超 `max_buffer_bytes`（65536）报 `buffer_too_large`。
- `jt808_reassembly`：分包帧（BodyAttr bit13 置位）按 `{phone,msg_id,seq}` 存 body 片（键 `pkg_seq`），集齐 `pkg_total` 后按序号拼接消息体、清分包位、去 pkg 字段、`reassembled => true`；不分包帧直接透传。上限：`pkg_total > max_reassembly_pieces`（512）→ `too_many_pieces`；累计字节 > `max_reassembly_bytes`（1 MiB）→ `too_many_bytes`；`pkg_seq` 越界 → `bad_piece_index`。

### 4.31.3 发布与应答

- destination = `jt808/<phone-hex>/<msg-id-hex>`（手机号原始字节大写十六进制 + 4 位消息 ID 十六进制；前缀可配 `destination_prefix`）；`payload` = **原始消息体**（不含帧头/属性/手机号/流水号/分包项/校验/定界），`payload_encoding => binary`，`persistence => durable`，`reliability => broker_queue:reliability()`；`proto_meta` 含 `client/phone/phone_hex/msg_id/msg_id_name/version2019/seq/has_pkg/pkg_total/pkg_seq/pkg_pieces/body_attr/body_len/checksum/reassembled`。
- publish 缝隙与 `coap_resource.erl` **完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **不回任何字节**：JT/T 808 平台侧应答（`0x8001` 通用应答、`0x8100` 注册应答、`0x9105` 多媒体上传应答等）属平台业务交互，本前端只做上行落地（ADR-043 D5）。这与 SL651（EOT/ACK）、HJ 212（CN=9014）不同——那两个协议有明确的链路级/命令级应答。

### 4.31.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**（`jt808_app_SUITE:disabled_starts_with_no_children` 钉住）；`enabled => true` 时每个 listener 起一个 ranch child。
- 6/10 字节 BCD 手机号是**终端标识**，不是可证明的秘密；`broker_security.require_auth` 命名 `jt808` 时本 app **拒绝启动**（`{error, {require_auth_unsupported, jt808}}`），其它协议名不影响本 app。
- 明文 TCP、无 ACL 身份；需要身份时在网关层做。

### 4.31.5 已知限制（与 ADR-043 对齐）

- **仅上行**：下行业务命令未做。
- **不做平台应答**：终端若要求 `0x8001`/`0x8100`/`0x9105` 等应答，需平台侧另行实现。
- **不做主动安全业务**：区域/苏标/粤标报警判定、驾驶行为分析留平台。
- **不做消息体业务解析**：定位/报警/多媒体等字段含义留业务层，`payload` 是原始字节。
- **坏帧与伪 `7E` 不可区分**：坏帧丢弃后从下一 `7E` 重扫。
- **分包键串键风险**：以 `{phone,msg_id,seq}` 为键，不同终端复用同一流水号但消息不同时理论上有串键风险。
- **第三方实现证据（2026-12-07，部分收窄）**：`test/protocol-compatibility/s13/thirdparty/jt808-go/` 引入真实公开 Go 库 `github.com/flash520/jtt808` v0.0.1，用其终端侧编码器产出真实 `0x0200` 位置汇报帧，被 `jt808_codec` + 真实监听器逐字节接受、发布到 `jt808/013912345678/0200`（`s13_e2e_conformance_SUITE:jt808_thirdparty_go` 进回归门禁）。仍是编码器而非完整终端 SDK 会话，只覆盖 0x0200 上行一条链路；不替换仓内 CT（真实 TCP socket、真实 WAL、真实订阅投递）。**2026-12-07 追加（解码侧交叉校验）**：`test/protocol-compatibility/s13/thirdparty/jt808-cld/` 再用**另一份独立公开实现** `github.com/cuteLittleDevil/go-jt808/protocol` v1.18.2（与 flash520 不同作者）对**上面那条被接受的 28 字节帧**逐字段解码（lat/lon/alt/speed/dir/time 与 flash520 编码值一致）并解两条 golden 帧的头（`JT2013` / `JT2019`），`run.sh` 复现 `decoded.json`——这是解码侧第三方 ↔ 第三方交叉校验，证明线格式非某一家库的私有约定；它**不新增 server 级 case**、不改变上述边界（前端仍把 `0x0200` 体当不透明字节发布，字段级解码是第三方库对线格式的理解，非我们在解析位置体）。

### 4.31.6 证据路径

`apps/broker_proto_jt808/test/` 六个 CT 套件（共 39 例）：

| 套件 | 例数 | 覆盖 |
|---|---|---|
| `jt808_app_SUITE` | 4 | 出厂零子进程、`enabled` 起 listener、`require_auth` 外科式门控、无关协议名照常起 |
| `jt808_codec_SUITE` | 12 | XOR 已知和、BodyAttr 字段、转义往返、2013 定位/应答/分包片 + 2019 定位五组向量、坏校验、截断 `more`、坏头、编码匹配与转义往返 |
| `jt808_frame_SUITE` | 7 | 一次两帧拆多、跨块续接、噪声重同步、坏校验后保留下帧、部分帧 `more`、孤立 `7E` 超限丢弃、缓冲超限 |
| `jt808_reassembly_SUITE` | 7 | 不分包透传、两片按序/乱序重组、独立键不混、超片数、坏片号、超字节 |
| `jt808_publish_SUITE` | 4 | destination 映射、真实 WAL 追加 + 实时订阅投递、proto_meta 字段、重组包 meta 标记 |
| `jt808_listener_SUITE` | 5 | 真实 TCP：单帧发布、一次发送两帧都发布、两分包片重组落地、坏校验后连接存活且好帧落地、空闲超时关连接 |

---

## 4.32 S13 追加（2026-12-06）：JT/T 1078 音视频流前端（只收流落地，ADR-044）

> 本节记录**第六个行业遥测协议前端**（总控计划 P5）的边界与实现口径，沿用 §4.27 已签认的模板骨架。与前五个「信令/报文」协议不同，它是**纯媒体流**：包内无转义、无校验、无应答，只有固定的媒体包头 + 不透明媒体体，包与包首尾相接，只靠 `30 31 63 64` 魔法字与长度字分帧；连接无握手，终端收 `0x9101` 后连媒体口即持续发流。**只收流落地**。

### 4.32.1 线格式与编码

- **媒体包**：`30 31 63 64 | V/P/X/CC(1)=0x81 | M/PT(1) | SN(2 BE) | SIM(BCD[sim_bytes]) | Channel(1) | DataType/Subpackage(1) | [Timestamp(8)] | [LastI(2)+LastF(2)] | BodyLen(2 BE) | Body`。
- **V/P/X/CC**：`0x81`（V=2,P=0,X=0,CC=1）。**M** = 完整数据帧边界标志；**PT** = 负载类型（98=H264、99=H265、6=G711A 等）。
- **DataType**：0=I、1=P、2=B、3=音频、4=透传；**Subpackage**：0=原子、1=首包、2=中间包、3=末包。
- **条件字段**：透传（DataType=4）**无**时间戳与区间；音频（3）**有**时间戳、**无**区间；视频（0/1/2）**有**时间戳 + LastI + LastF。
- **头长（`sim_bytes=6`，含魔法与长度字，不含体）**：视频 30、音频 26、透传 18；**长度字偏移**：视频 28、音频 24、透传 16；整包长 = 长度字偏移 + 2 + BodyLen。
- **SIM 长度可配**：`sim_bytes=6`（JT/T 1078-2016）或 `10`（粤标）；后者使 DataType 之后所有偏移整体右移。
- **无转义、无校验、无填充**；首尾相接，只靠魔法字与长度字分帧。
- **真实向量逐字节钉死**（生成器与参考算法逐字节一致、并用 SmallChi/JT1078 README 官方向量核对）：视频 P 帧 `3031636481E20001011234567810011000000000000003E8028000280005000001AABB`；I 帧三片 `303163648162000B012345678901020100000000000007D0000000000006000000010101` / `…000C…020202` / `…000D…030303`（M=0,0,1，sub=1,2,3）；音频 `303163648186000501123456781001300000000000000BB8000401020304`（PT=6，无区间）；透传 `303163648180000601123456781001400003090909`（无时间戳/区间）。

### 4.32.2 连接与分帧

- `jt1078_listener`（ranch_protocol）+ `jt1078_conn`：每连接一个进程，`ranch:handshake/1` 取 socket 后 `{active, once}` 循环；超出 `idle_timeout_ms` 主动关连接。
- `jt1078_frame:push/4,5`：找 `30 31 63 64`，读包头驱动的长度字，**凑齐整包才前进**；坏 DataType、不可信长度、解码失败均丢一字节重扫；保留末 3 字节让跨块魔法字不丢；缓冲超 `max_buffer_bytes`（65536）报 `buffer_too_large`，包长超 `max_packet_bytes`（2048）视为坏帧重同步。

### 4.32.3 聚合、发布与应答

- **分组键** `{Sim, Channel, PayloadType}`：同通道视频（PT=98）与音频（PT=6）各走各的累加器，绝不混字节。
- **聚合粒度 = 媒体帧**：媒体体按到达顺序追加；当 **`M=1`** 或 **分包标记为 0（原子）/ 3（末包）**时立即 emit 一个 blob 并清空该键。
- **上限**：某键累计字节超 `max_stream_bytes`（默认 4 MiB）立即 emit 并标 `truncated => true`、重新累加；`max_streams`（默认 64）限单连接并发累加器，超限报 `too_many_streams`。
- **关闭 / 空闲**：`flush` 所有未 emit 的键，逐条发布后关连接（突然停流的半帧不丢）。
- destination = `jt1078/<sim-hex>/<channel-hex>`（SIM 原始字节大写十六进制 + 2 位通道十六进制；前缀可配 `destination_prefix`）；不同 PT 的 blob 落同一 destination，`proto_meta.payload_type` 区分。`payload` = 该帧原始媒体体、`payload_encoding => binary`、`persistence => durable`、`reliability => broker_queue:reliability()`；`proto_meta` 含 `client/sim/sim_hex/channel/payload_type/payload_type_name/data_type/data_type_name/stream_type/sn_first/sn_last/packet_count/bytes/truncated/frame_boundary/timestamp/last_iframe_interval/last_frame_interval`。
- publish 缝隙与 `coap_resource.erl` **完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **不回任何字节**：媒体连接无平台应答；控制信令 `0x9101`/`0x9102`/`0x9105` 由 P4 的 JT/T 808 信令通道负责，本 app 不碰。

### 4.32.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**（`jt1078_app_SUITE:disabled_starts_with_no_children` 钉住）；`enabled => true` 时每个 listener 起一个 ranch child。
- 6/10 字节 BCD SIM 是**终端标识**，不是可证明的秘密；`broker_security.require_auth` 命名 `jt1078` 时本 app **拒绝启动**（`{error, {require_auth_unsupported, jt1078}}`），其它协议名不影响本 app。
- 明文 TCP、无 ACL 身份；需要身份时在网关层做。

### 4.32.5 已知限制（与 ADR-044 对齐）

- **只收流落地**：不转码、不重封装（FLV/HLS/PS）、不做 RTP/RTSP/WS 分发、不解析媒体负载语义（NALU/关键帧/音视频同步留消费侧）。
- **不回任何字节**：媒体连接无应答；控制信令归 P4。
- **坏帧与伪魔法字不可区分**：坏包头丢弃一字节后从下一 `30 31 63 64` 重扫。
- **跨帧拼接风险**：同通道同 PT 交错发多帧而未置位边界标志时，理论上会跨帧拼接（按协议 M 位/分包标记应正确置位）。
- **SIM 长度**：仅支持 `sim_bytes=6`（2016）与 `10`（粤标）；其它厂商变体需以实际抓包复核。
- **第三方实现证据（2026-12-07，部分收窄）**：`test/protocol-compatibility/s13/thirdparty/jt1078-go/` 引入真实公开 Go 库 `github.com/cuteLittleDevil/go-jt808/protocol/jt1078` v1.18.2（作者独立于 808 那份），用其编码器产出真实 JT/T 1078-2016 G.711A 音频帧（34 字节线上 / 8 字节媒体体），被 `jt1078_codec` + 真实监听器逐字节接受、发布媒体体到 `jt1078/013912345678/01`（`s13_e2e_conformance_SUITE:jt1078_thirdparty_go` 进回归门禁）。仍是**编码器**而非完整终端的「注册→推流→断线重连」会话，仅覆盖音频上行一条链路；不替换仓内 CT（真实 TCP socket、真实 WAL、真实订阅投递）。**2026-12-07 追加（解码侧交叉校验，补齐该族唯一单方向）**：`test/protocol-compatibility/s13/thirdparty/jt1078-assettrack/` 再用**另一份独立公开实现** `github.com/assettrackhq/jt808`（`stream` 子包 v0.3.0，Apache-2.0、零依赖、与 cuteLittleDevil 不同作者）对**上面那条被接受的 34 字节帧**以及 `golden_vectors.json` 的 `audio`/`video_p`/`transparent` 三帧做**解码**（覆盖音频/视频/透传三种头型），SIM/信道/PT/marker/SN/类型/分包/时间戳/载荷与 `jt1078_codec` 逐字段一致，`run.sh` 复现 `decoded.json`。这是解码侧第三方 ↔ 第三方交叉校验，**不新增 server 级 case**；如实标出该库不暴露 V/P/X/CC 与视频帧间隔、SIM 以 BCD 数字串而非原始字节 hex 呈现（同一 6 字节、两种表示）。

### 4.32.6 证据路径

`apps/broker_proto_jt1078/test/` 六个 CT 套件（共 39 例）：

| 套件 | 例数 | 覆盖 |
|---|---|---|
| `jt1078_app_SUITE` | 4 | 出厂零子进程、`enabled` 起 listener、`require_auth` 外科式门控、无关协议名照常起 |
| `jt1078_codec_SUITE` | 11 | 视频 P 帧/I 帧三片/音频/透传/SIM=10 五类逐字节、头长与长度字、`more`、坏魔法字、坏 DataType、编码往返 |
| `jt1078_frame_SUITE` | 8 | 单包、一次两包、跨块续接、噪声重同步、坏 DataType 重同步、部分包 `more`、魔法字跨块、缓冲超限 |
| `jt1078_aggregate_SUITE` | 7 | 原子帧即发、分片末包重组、sim-hex 大小写、独立键不混、上限截断重置、flush 半帧、超并发流 |
| `jt1078_publish_SUITE` | 4 | destination 映射、真实 WAL 追加 + 实时订阅投递、proto_meta 字段、分片 blob meta 标记 |
| `jt1078_listener_SUITE` | 5 | 真实 TCP：单帧发布、一次发送两帧都发布、三片分帧重组为一 blob、半帧关闭 flush、空闲超时关连接 |

---

## 4.33 S13 追加（2026-12-07）：JT/T 809 平台间数据交换前端（ADR-045）

> 本节记录**第七个行业遥测协议前端**的边界与实现口径，沿用 §4.27 模板骨架。它是**平台 ↔ 平台**协议（上级/下级平台），不是终端协议；只收上行，不回任何字节。

### 4.33.1 线格式与编码

- **帧**：`5B | MsgLength(4 BE) | MsgSN(4 BE) | BusinessType(2 BE) | MsgGNSSCENTERID(4 BE) | Version(3) | EncryptFlag(1) | EncryptKey(4 BE) | [Time(8) 仅 2019] | Body | CRC16(2 BE) | 5D`。
- **转义**（定界符之间）：`5B→5A01`、`5A→5A02`、`5D→5E01`、`5E→5E02`；裸 `5B`/`5D` 只在帧边界。
- **MsgLength** = 未转义整帧长（含两定界符与 CRC）；固定长 2011 26 / 2019 34，`BodyLen = MsgLength - 固定长`。
- **CRC** = CRC-16/CCITT-FALSE（poly `0x1021` init `0xFFFF`，无反射/无终值异或），覆盖 header+body。
- **2019 版**在 EncryptKey 后多 8 字节 UTC 时间；线格式不自我标识，靠配置 `version2019` 选择。
- **真实向量**（C# `JT809` 登录报文，72 字节）逐字节吻合：`5B000000480000008510010133EFB8010000000000270F0133EFB832303138303932303132372E302E302E31000000000000000000000000000000000000000000000003296A915D` → `business_type=0x1001 / msg_sn=0x85 / gin=0x0133EFB8 / version=<<1,0,0>> / encrypt_key=0x270F / body_len=46 / crc=0x6A91`，重编码一致。

### 4.33.2 连接与分帧

- `jt809_listener`（ranch_protocol）+ `jt809_conn`：每连接一进程，`{active, once}` 循环，超 `idle_timeout_ms` 主动关连接。
- `jt809_frame:push/4,5`：找 `5B`、取到下一个裸 `5D` 作候选，`unescape + 长度 + CRC` 通过才接受；坏候选丢一字节重扫；`5B` 超 `max_frame_bytes` 无配对即丢弃；缓冲超 `max_buffer_bytes` 报错；末尾 `5B` 保留。

### 4.33.3 发布与应答

- destination = `jt809/<gnss-center-id-hex>/<business-type-hex>`；`payload` = 报文体原始字节，走与 `coap_resource` **同一** publish 缝隙。
- `proto_meta` 含 `msg_sn/business_type/business_type_name/gnss_center_id/version/encrypt_flag/encrypt_key/version2019/time/body_len/checksum`；交换类业务（`0x1200/0x1300/0x1400/0x1500/0x1600/0x9200/0x9300/0x9400/0x9500/0x9600`）另加 `vehicle_no/vehicle_color/sub_business_type`。
- **不回任何字节**：登录/注销/链路检测应答与所有下行请求由平台侧另实现。

### 4.33.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`：supervisor **零子进程、零 socket**；`enabled => true` 时每 listener 一个 ranch child。
- 4 字节 GNSS 中心号不是可证明的秘密；`require_auth` 命名 `jt809` 时本 app 拒绝启动（`{error, {require_auth_unsupported, jt809}}`）。

### 4.33.5 已知限制（与 ADR-045 对齐）

- **只收上行**、**不回任何字节**；平台握手与应答未做。
- **版本二态**：2019 的 8 字节时间靠配置选择，两种版本混跑需按对端分别配置。
- 加密体只透传 `encrypt_flag/encrypt_key`，不解密；子业务体不建模。
- 明文 TCP、无 ACL 身份；伪定界符只能靠 CRC 筛除。

### 4.33.6 证据路径

`apps/broker_proto_jt809/test/` 四套件（共 25 例）：`jt809_app_SUITE` 4 / `jt809_codec_SUITE` 9 / `jt809_frame_SUITE` 6 / `jt809_listener_SUITE` 6。

- **第三方实现交叉核对（2026-12-08）**：`test/protocol-compatibility/s13/thirdparty/jt809-csharp/` 用真实公开 C# 库 `github.com/SmallChi/JT809`（MIT，钉死提交 `4e3d2ce`）编码一条 `0x1200`（UP_EXG_MSG）承载子业务 `0x1201`（车辆注册上传）的**下级平台→上级平台**帧，`EncryptKey=0x5B5A5D5E` 迫使库自己的转义把 `5A01/5A02/5E01/5E02` 四种转义对全写上线上（不是一条「刚好没有保留字节」的顺风帧）；该帧被 `jt809_codec` + 真实监听器逐字节接受、`encode/1` 逐字节回环、发布到 `jt809/0133EFB8/1200`（`s13_e2e_conformance_SUITE:jt809_thirdparty_csharp` 进回归门禁），库又用它自己的 `Deserialize` 解我们已提交的 golden `login_2011`（`0x1001`）并与字段一致。**边界**：该库正是本 codec 的建模参考，属**对参考实现的交叉核对**，不是独立实现，不关闭「真正外部平台 SDK 完整会话」项；上游面向 `net10.0`，`run.sh` 只在仓树之外私有副本里改配构建为 `net8.0`、不改源码。

---

## 4.34 S13 追加（2026-12-07）：JT/T 905 出租汽车前端（ADR-046）

> 本节记录**第八个行业遥测协议前端**。帧形态接近 JT/T 808（`7E`/`7D`/XOR），但 ISU 为 6 字节 BCD、无 2019 头、无分包项，故独立成 app。

### 4.34.1 线格式与编码

- **帧**：`7E | MsgID(2 BE) | DataLength(2 BE) | ISU(6 BCD) | MsgNum(2 BE) | Body(DataLength) | CheckCode(1 XOR) | 7E`。
- **转义**：`7D 01→7D`、`7D 02→7E`；裸 `7E` 只在边界。
- **CheckCode** = MsgID 到 body 末的逐字节异或（不含定界符与校验字节）。
- **无 2019 头、无分包项**。
- **真实向量**（C# `0x0200` 位置汇报，43 字节）：`7E020000271122334455660001000000010000000200BA7F0E07E4F11C003C002110152110100104000004B00202006F0302006F1C7E` → `msg_id=0x0200 / isu=112233445566 / msg_num=1 / body_len=39 / checksum=0x1C`，重编码一致。

### 4.34.2 连接与分帧

- `jt905_listener` + `jt905_conn`：每连接一进程，`{active, once}` 循环，超时关连接。
- `jt905_frame:push/3,4`：找 `7E`、取到下一个裸 `7E` 作候选，`unescape + XOR` 通过才接受；坏候选丢一字节重扫；超 `max_frame_bytes` 无配对即丢弃；缓冲超 `max_buffer_bytes` 报错。

### 4.34.3 发布与应答

- destination = `jt905/<isu-hex>/<msg-id-hex>`；`payload` = 消息体原始字节，走同一 publish 缝隙。
- `proto_meta` 含 `isu/isu_hex/msg_id/msg_id_name/msg_num/body_len/checksum`。
- **不回任何字节**：通用/注册/参数/控制等平台侧消息未做。

### 4.34.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`，零子进程零 socket。
- 6 字节 BCD ISU 不是秘密；`require_auth` 命名 `jt905` 时拒绝启动（`{error, {require_auth_unsupported, jt905}}`）。

### 4.34.5 已知限制（与 ADR-046 对齐）

- **只收上行**、**不回任何字节**；平台应答与下发未做。
- **仅 6 字节 BCD ISU**；其它变体需实际抓包复核。
- 不做消息体业务解析；明文 TCP、无 ACL 身份。

### 4.34.6 证据路径

`apps/broker_proto_jt905/test/` 四套件（共 24 例）：`jt905_app_SUITE` 4 / `jt905_codec_SUITE` 9 / `jt905_frame_SUITE` 6 / `jt905_listener_SUITE` 5。

- **第三方实现交叉核对（2026-12-08）**：`test/protocol-compatibility/s13/thirdparty/jt905-csharp/` 用真实公开 C# 库 `github.com/SmallChi/JT905`（MIT，钉死提交 `8fe20a5`）编码一条 `0x0200` 位置汇报帧，消息流水号 126（`0x007E`）**强制触发 `7D/7E` 转义**，因此这条证据同时覆盖反转义路径；该帧被 `jt905_codec` + 真实监听器逐字节接受、发布到 `jt905/103456789012/0200`（`s13_e2e_conformance_SUITE:jt905_thirdparty_csharp` 进回归门禁），库又用它自己的解码器解我们已提交的 golden `location_0200`。**边界**：该库正是本 codec 的建模参考，属**对参考实现的交叉核对**，不是独立实现，不关闭「真正外部终端 SDK 完整会话」项；上游面向 `net10.0`，`run.sh` 只在仓树之外私有副本里改配构建为 `net8.0`、不改源码。

---

## 4.35 S13 追加（2026-12-07）：GB/T 32960 新能源汽车前端（ADR-047）

> 本节记录**第九个行业遥测协议前端**（`SmallChi/JTNewEnergy` 对应的 GB/T 32960）。`##` 起头、数据单元长度自定界、尾部一字节 BCC，与既有前端都不同。

### 4.35.1 线格式与编码

- **帧**：`23 23 | MsgID(1) | AskID(1) | VIN(17 ASCII) | EncryptMethod(1) | DataUnitLength(2 BE) | DataUnit | BCC(1)`。
- **BCC** = 从 MsgID 到数据单元末（`[2..len-2]`）逐字节异或。
- **无转义**：靠 `DataUnitLength` 自定界，数据单元内的 `##` 不是帧起点。
- **EncryptMethod**：`0x01` 明文、`0x02` RSA、`0x03` AES128；本前端只落地 `0x01`，其它**拒绝落地**（`{error, {unsupported_encryption, M}}`）。
- **真实向量**（C# 设备端）：心跳 `232307FE3132333435363738390000000000000000010000C9` → `msg_id=0x07 / ask_id=0xFE / VIN="123456789" / enc=1 / len=0 / BCC=0xC9`；登入 `232301FE313233343536373839000000000000000001002A130116173738000131323334353637383939383736353433323130300304313233343435363739383730FD` → `msg_id=0x01 / len=42 / BCC=0xFD`。两向量重编码一致。

### 4.35.2 连接与分帧

- `jt32960_listener` + `jt32960_conn`：每连接一进程，`{active, once}` 循环，超时关连接。
- `jt32960_frame:push/3,4`：找 `##`、凑齐 24 字节头读 `DataUnitLength`、按 `24+Len+1` 等齐；长度 > 65531 或整帧超 `max_frame_bytes` 视为伪魔法字丢一字节重扫；缓冲超 `max_buffer_bytes` 报错；末尾 1 字节 `#` 保留。

### 4.35.3 发布与应答

- destination = `jt32960/<vin>/<msg-id-hex>`（VIN 去尾 NUL，空则 `unknown`）；`payload` = 数据单元原始字节，走同一 publish 缝隙。
- `proto_meta` 含 `vin/msg_id/msg_id_name/ask_id/encrypt_method/data_unit_length/checksum`。
- **不回任何字节**：平台应答、时间同步、查询/设置/控制未做。

### 4.35.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`，零子进程零 socket。
- 17 字节 VIN 不是秘密；`require_auth` 命名 `jt32960` 时拒绝启动（`{error, {require_auth_unsupported, jt32960}}`）。

### 4.35.5 已知限制（与 ADR-047 对齐）

- **只收上行**、**不回任何字节**。
- **仅明文数据单元**：RSA/AES 体不支持解密，落地前即拒绝。
- 数据单元业务明细不解析；明文 TCP、无 ACL 身份。

### 4.35.6 证据路径

`apps/broker_proto_jt32960/test/` 四套件（共 30 例）：`jt32960_app_SUITE` 4 / `jt32960_codec_SUITE` 12 / `jt32960_frame_SUITE` 8 / `jt32960_listener_SUITE` 6。

- **第三方实现交叉核对（2026-12-08）**：`test/protocol-compatibility/s13/thirdparty/jt32960-csharp/` 用真实公开 C# 库 `github.com/SmallChi/JTNewEnergy`（`JTNE.Protocol`，MIT，钉死提交 `16c058c`）编码一条 `0x04` 车辆登出帧（golden 向量未覆盖该消息），被 `jt32960_codec` + 真实监听器逐字节接受、发布到 `jt32960/123456789/04`（`s13_e2e_conformance_SUITE:jt32960_thirdparty_csharp` 进回归门禁），库又用它自己的解码器解我们已提交的 golden `login_01` / `heartbeat_07`。**实测记录的库侧限制**：`JTNE_0x07_Device` 未挂 formatter，故心跳体**不能编码**（只能解码）；零长度数据单元解出 `Bodies=null`。**边界**：该库正是本 codec 的建模参考，属**对参考实现的交叉核对**，不是独立实现，不关闭「真正外部终端 SDK 完整会话」项；上游为 `netstandard2.0`，任何现代 .NET SDK 均可构建。

---

## 4.36 S13 追加（2026-12-07）：JT/T 主动安全附件前端（ADR-048）

> 本节记录**第十个行业遥测协议前端**（`SmallChi/JTActiveSafety` 对应的主动安全附件服务端）。魔法字 `30 31 63 64` 与 JT/T 1078 相同，但布局完全不同，必须分端口、分 codec。

### 4.36.1 线格式与编码

- **帧**：`30 31 63 64 | FileName(50 UTF-8, NUL 填充) | Offset(4 BE) | Length(4 BE) | Body(Length)`。
- **头长 62**，整帧 = `62 + Length`；`Offset` 是该块在整文件中的字节偏移。
- **无转义/无校验**：靠 `Length` 自定界。
- **真实向量**（C# 测试，67 字节）：`30 31 63 64` + `"alarm.xlsx"` + 40×NUL + `00 00 00 01` + `00 00 00 05` + `01 02 03 04 05` → `file_name="alarm.xlsx" / offset=1 / length=5 / body=<<1,2,3,4,5>>`，重编码一致。

### 4.36.2 连接与分帧

- `jtactive_listener` + `jtactive_conn`：每连接一进程，`{active, once}` 循环，超时关连接。
- `jtactive_frame:push/3,4`：找 `30 31 63 64`、凑齐 62 字节头读 `Length`、按 `62+Length` 等齐；整帧超 `max_frame_bytes`（默认 131072）或长度不可信即丢一字节重扫；缓冲超 `max_buffer_bytes`（默认 262144）报错；末尾 3 字节保留。

### 4.36.3 发布与应答

- destination = `jtactive/<file-name>`（去尾 NUL，空则 `unknown`）；同一文件不同块落同一 destination。
- `payload` = 块原始字节；`proto_meta` 含 `file_name/file_name_raw/offset/length`，消费侧按 `offset` 顺序拼接。
- **不回任何字节**：上传/查询应答未做；**不重组文件**。

### 4.36.4 凭据与出厂姿态

- 出厂 `enabled => false`、`listeners => []`，零子进程零 socket。
- 文件名与偏移不是秘密；`require_auth` 命名 `jtactive` 时拒绝启动（`{error, {require_auth_unsupported, jtactive}}`）。

### 4.36.5 已知限制（与 ADR-048 对齐）

- **只收块**、**不回任何字节**；乱序/丢块/重复块由消费侧处理。
- 文件名含 `/` 会进 destination；魔法字与 JT/T 1078 相同，必须分端口。
- 不做附件内容解析；明文 TCP、无 ACL 身份。

### 4.36.6 证据路径

`apps/broker_proto_jtactive/test/` 四套件（共 25 例）：`jtactive_app_SUITE` 4 / `jtactive_codec_SUITE` 8 / `jtactive_frame_SUITE` 7 / `jtactive_listener_SUITE` 6。

- **第三方实现交叉核对（2026-12-08）**：`test/protocol-compatibility/s13/thirdparty/jtactive-csharp/` 用真实公开 C# 库 `github.com/SmallChi/JTActiveSafety`（MIT，钉死提交 `c75e065`）编码 `alarm.xlsx` 的**第二块** 6 字节分片（`offset=5`，golden 只覆盖 `offset=0` 的首块与零长度块），被 `jtactive_codec` + 真实监听器逐字节接受、发布到 `jtactive/alarm.xlsx`，`proto_meta` 的 `offset=5`/`length=6` 一并命中（`s13_e2e_conformance_SUITE:jtactive_thirdparty_csharp` 进回归门禁），库又用它自己的解码器解我们已提交的 `attachment_alarm_xlsx` / `attachment_empty_bin`。**实测记录的库侧行为**：序列化器写的是 `package.Bodies.Length` 而非调用方设的 `Length`，故驱动只设 `Bodies`、不假装能控制长度字段。**边界**：该库正是本 codec 的建模参考，属**对参考实现的交叉核对**，不是独立实现，不关闭「真正外部终端/附件 SDK 完整会话」项；上游为 `net10.0`/`LangVersion 13`，`run.sh` 只在仓树之外私有副本里改配构建为 `net8.0`/`latest`、不改源码。

---

## 5. 冻结契约一致性（T17 签认，2026-11-06）

> 本节是 **Gate S1 的签认记录**，不是 S5 的兼容性结论。它回答一个问题：上表 MQTT 行的语义边界，是否真的由三份冻结 ADR 决定，而不是由实现细节偶然决定。复核对象是 T2~T15 的最终代码（commit `a8608d9` 前的实现状态，文档改动不触及代码）。

### 5.1 机械核对结果

| 冻结契约 | 核对方式 | 结果 |
|---|---|---|
| ADR-009 §9.1 的 `#broker_message{}` | `record_info(fields, broker_message)`（含头文件编译） | 13 个字段**同名同序**，`size=14`；`partition_id()` 仍是 `non_neg_integer()`，`sync_mode()` 仍是三值枚举 |
| ADR-010 §10.1 的 Router behavior | `broker_router:behaviour_info(callbacks)` / `optional_callbacks` | 5 项回调一致；`optional_callbacks = [{on_partition_change,2}]`；`#route_ctx{}` 三字段一致（按 H6 批注放在 `include/broker_router.hrl`） |
| ADR-010 §10.2 的边界 | 源码引用检查 | `apps/broker_router/src/` 对 `broker_storage` / `broker_subscription` 的引用**只在注释**，无调用 |
| ADR-011 §11.1 的 Storage behavior | `broker_storage:behaviour_info(callbacks)` + 两个后端声明 | 恰为 8 项；WAL / memory 都 `-behaviour(broker_storage)` 并导出全部 8 项 |
| ADR-011 §11.4 的 capability | 常量核对 | WAL `[os_buffer, fsync]`、memory `[os_buffer]`；两后端都对超能力 `sync_mode` 报错而非降级 |
| roadmap §3.4 的协议门禁 | `ls apps/broker_proto_*` | 只有 `broker_proto_mqtt` |

结论：**未发现实现偏离冻结 API，无需触发 ADR 修订。**

### 5.2 Gate「订阅位置不丢」措辞（E1）的正式绑定

E1 的解释已写入 [ADR-011 附录 11.7](adr/011-broker-storage-behavior.md#117-附录gate订阅位置不丢的措辞解释v03-复审已确认) 并签认。它约束上表 MQTT 行的三件事，边界如下：

| 承诺 | 断言 | 容忍度 | 对协议对端可见的表现 |
|---|---|---|---|
| 已 ACK 消息不丢（PUBACK 过） | R1a | **零容忍** | 客户端收到 PUBACK 的消息，broker 重启后仍能读出 |
| 订阅**集合**不丢 | R1b | **零容忍** | 非 clean 重连 `session_present=1`，无需重发 SUBSCRIBE |
| 消费 **cursor** 不丢 | R3 | 有界回退 ≤`cursor_max_regress`（默认 64 / 100 ms；可配 1 / 0 逼近零回退） | 崩溃后可能重复投递已 ack 之后的少量消息；不会跳读、不会丢 |
| 未 ACK 消息重投 | R3(ii) + R7 | 至少一次（允许重复） | 重连后按 cursor 重发；同一条未 ack 消息在本连接内只投一次（无重试定时器） |

因此 §4 第 5 条"at-least-once 的 S1 形状"是**契约的一部分**，不是实现缺陷：默认档的重复窗口就是 `cursor_max_regress` / `inflight_flush_interval_ms` 的取值；想要更小窗口就配零回退档，代价是逐条 fsync。Producer 侧的 durability 与消费侧的 cursor 回退是两个独立承诺，不可互相借用措辞。

### 5.3 本节不改变的内容

- §4 的 MQTT 能力集合与 6 条限制**一条未改**；T17 没有新增协议能力，也没有修产品代码。
- S2 的 QoS2 / Retain / Will / MQTT 5 仍按 roadmap §4.1 补齐；届时本文件的 MQTT 行升级为 S5 终态，并重新跑一遍真实客户端套件。
- 三份 ADR 的冻结文本未改，只增加了 T17 复核/签认批注（ADR-009/010 的验证段、ADR-011 §11.7 与验证段）。
