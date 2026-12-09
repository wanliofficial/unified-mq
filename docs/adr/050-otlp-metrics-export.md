# ADR-050：OTLP/HTTP 指标推送——`broker_metrics` 之上的导出层（默认关闭，无外部依赖）

- **状态**：已采纳（2026-12-09）
- **日期**：2026-12-09
- **关联**：ADR-016（可观测最小集与「无外部依赖」；§16.1 把 HTTP 暴露 / Prometheus / OTel 留到 S6 届时只加导出层）、ADR-001（协议与内核分离）、ADR-009（`#broker_message{}` 冻结）
- **关联文档**：[`docs/todo.md`](../todo.md)「当前真缺口」#3、[`docs/security.md`](../security.md) §12.6 第 6 条、[`docs/operations.md`](../operations.md) §3.1/§3.2/§8、[`docs/architecture.md`](../architecture.md)（可观测性出口）

## 背景（Context）

`broker_metrics`（ADR-016）拥有**冻结的封闭键集**（约 34 个 counter / gauge / histogram），用无锁的 `counters` / `atomics` / `persistent_term` 承载，并提供纯读 `snapshot/0`。它只有两种出口：

1. **拉取**：`broker_admin_http:metrics_text/0` 把 `snapshot/0` 渲染成 Prometheus 文本 exposition 0.0.4，在 `GET /metrics` 暴露（默认仅环回，需 `AdminToken`）；
2. **周期日志**：`broker_metrics_server` 每 `report_interval_ms`（默认 60 s）写一行摘要。

`docs/todo.md` #3 把「OTel 导出」记为剩余缺口。缺口的具体形状是：**没有推送（push）出口**。一个只做拉取的 broker 要求采集器主动来 scrape；这在采集器与 broker 不在同一网络、或 broker 在 NAT/容器后而采集器无法拨入时，就够不着。OpenTelemetry 生态的标准做法是**节点主动把指标推送（push）到采集器**，这正是本 ADR 要补的一层。

ADR-016 §16.1 已为此留好了边界：

> HTTP 暴露 / Prometheus / OpenTelemetry 统一留到 S6（运维化）；届时只增加导出层（读 `snapshot/0`），**不改计数点**。

本 ADR 就是那个「导出层」，且严格兑现「不改计数点」——`broker_metrics` 的键集、写 API、存储都不动，只在它之上加一个可选进程。

## 决策（Decision）

### D1. 推送层是 OTLP/HTTP（JSON 编码），不是 protobuf

- 走 **OTLP/HTTP**（`POST …/v1/metrics`，`content-type: application/json`）。OTLP/HTTP 定义了 protobuf 与 `http/json` 两种 wire 编码，采集器（如 the collector / OTEL Collector）对二者**等价接受**。
- 选 **JSON** 而非 protobuf，是为了兑现 ADR-016「无外部依赖」：proto3 的 JSON 编码是纯数据变换，`json` 是 **OTP stdlib 模块**（OTP 27+），不需要引入 protobuf 编解码库（那是第三方包，会进入发行版）。
- 这是一个**协议桥**，不是一个依赖：`inets`（`httpc`）与 `ssl` 都是 OTP 应用，不是新依赖。

### D2. 形状：`resourceMetrics → scopeMetrics → metrics`，时间性 CUMULATIVE

- 请求体是 proto3 JSON 形式的 `ExportMetricsServiceRequest`：`resourceMetrics[] → scopeMetrics[] → metrics[]`。
- `resource` 带 `service.name`（默认 `unified-mq`）、`service.instance.id`（`node()`）、`telemetry.sdk.language = erlang`；`scope` 带 `name = broker_metrics` 与 app 版本。
- 值语义与 `broker_metrics` 一致：counter → `sum`（`aggregationTemporality = 2`（CUMULATIVE）、`isMonotonic = true`）；gauge → `gauge`（**无** `sum`）；histogram → `histogram`（`explicitBounds` + `bucketCounts`）。
- proto3 JSON 的数字规则照办：`count` / `sum`（整数值时）/ `timeUnixNano` / `startTimeUnixNano` / `bucketCounts` 一律是十进制**字符串**；`explicitBounds` 是 JSON 数字。
- **不新增 `broker_metrics` 键**：导出层只搬运既有快照，键集保持 ADR-016 冻结（§16.2 的「禁止高基数」继续成立）。

### D3. `startTimeUnixNano` 用指标纪元，不是导出器启动时间

- 每个数据点的 `startTimeUnixNano` 取 `broker_metrics:start_time_unix_nano/0`（指标累积纪元），**不是**导出器的启动时间。
- 理由：值是单调累积的。若导出器重启后用「自身启动时间」当 start，采集器会把「导出器重启」误读成「计数器归零 → 速率尖峰」。用指标纪元，重启前后同一条累积序列对得上，速率正确。
- 为此给 `broker_metrics` 加了一个只读访问器 `start_time_unix_nano/0`（`init/0` 时记一次 `?PT_START`）；这是导出层所需的**唯一**对 `broker_metrics` 的触碰，不写、不改键、不热路径。

### D4. 默认关闭；导出器进程缺省不存在

- 导出器是 `broker_metrics_sup` 的子进程，**仅当** `broker_metrics.otlp.enabled = true` 时才挂。默认 `enabled = false`，此时**导出器进程根本不存在**，节点不为它付出任何代价（不启动 `inets` 的调用方、不拨任何网络）。这与「未启用时 `broker_security_jwks` 不启动」的既有姿态一致。
- 关闭时 `broker_metrics` 的全部行为不变（ADR-016 §16.4「不改变行为」继续成立）。

### D5. 安全边界：明文只许环回，TLS 默认校验

- 端点 `https://` 一律允许。
- 端点 `http://` **仅**当**目标是环回**（`127.0.0.1` / `localhost` / `::1`）**或**显式 `allow_http = true` 时允许；对端是远程主机时明文会**在链路上裸传指标**，一律拒绝（`validate_config` 直接返回 `{error, …}`，启动即失败、不做静默 no-op）。
- `https` 默认 `tls_verify = true`（`verify_peer` + 主机名校验 + 系统 CA / 配置 `cacerts`）；只对**自己控制的私有采集器**才允许降级为 `verify_none`。
- 传输复用 ADR-049 的 `broker_security_jwks` 约定（`httpc`、`body_format=binary`、`connect_timeout`/`timeout`、`autoredirect=false`），两个模块的安全姿态保持一致。

### D6. 永不失败节点、永不上热路径

- `export/1` 全程 `try`：采集器宕机、证书错误、编码里的任何异常，都收敛成 `{error, Reason}` + 一条 warning 日志，**绝不**让导出进程（进而 `broker_metrics` app）崩溃。
- 导出器是独立 `one_for_one` 子进程；`broker_metrics` 写路径（`inc`/`observe`/`gauge*`）与它**无任何调用关系**，它只读 `snapshot/0`。
- 额外请求头（如采集器鉴权 token）经可配 `headers` map 注入。

## 后果（Consequences）

- **正向**：采集器与 broker 不在同一网络、或 broker 在 NAT/容器后拨不进来时，节点能**主动推送**指标；与既有 `GET /metrics` 拉取出口互补（同一份 `snapshot/0`，两种消费方式）。默认关闭，升级不改变既有部署行为；零第三方依赖。
- **负向 / 已知限制**：
  - **节点本地、进程内、in-memory**：无集群聚合、无落盘、无跨节点共享；导出器重启只是重新登记同一条累积序列（采集器按 `service.instance.id` = `node()` 区分各节点，需要时可按该维度聚合）。
  - 只做 **CUMULATIVE** 时间性、不做 delta；只推 **metrics**，**不做 trace / log 导出**——`broker_event_trace` 仍是 W3C 上下文**传播**，不是 span 发射器，本 ADR 不把它变成发射器。
  - 用 JSON 编码而非 protobuf：body 更大、序列化更慢；对低频（默认 60 s）的指标推送可接受，若将来要极致省带宽可另开 protobuf 变体（不改本 ADR 的语义）。
  - 首帧前若采集器不可达会丢该帧（`{error,_}` 记日志），不做本地缓冲 / 重试队列——与 ADR-016「无外部依赖、无额外进程」的克制一致；需要可靠缓冲应交给采集器侧的队列。

## 证据计划（实现时逐条落地）

- `broker_metrics_otlp_SUITE`（16 例）：
  - **纯 payload 用例**（不碰 socket）：`resourceMetrics→scopeMetrics→metrics` 形状、counter 的 CUMULATIVE(`2`)+monotonic、gauge 无 `sum`、histogram 桶对齐（`bucketCounts` 长度 = `explicitBounds` 长度 + 1、`*_us` 键带 `unit=us`）、`encode` 与 `json:decode` 往返、`startTimeUnixNano` 取指标纪元。
  - **真 socket 出口用例**（进程内采集器 stub，复用 JWKS 的 HTTP stub 模式）：`POST /v1/metrics` + `application/json` + OTLP body、额外请求头透传、非 2xx → `{error,{http_status,Code,_}}`、采集器 down 不崩、周期 push（真 gen_server 定时器）。
  - **配置闸门**：`enabled=false` 时 `export_once()` → `{error,disabled}`、非法 `interval_ms` → `{error,{invalid_otlp_config,{interval_ms,positive_integer}}}`、远程明文 `http://` 拒绝、环回明文允许 + 远程需 `allow_http` opt-in、`https` 恒允许、默认 `enabled=false`。
- **变异验证**：
  - 把 `init/1` 的定时器去掉 → `started_exporter_pushes_on_its_interval` 红（收到 0 个请求）后恢复；
  - `export_once_honours_disabled` 与推送用例保证「不 push 就红」，防止导出退化成 no-op 仍显示通过。
- **门禁**：`rebar3 ct`（全量，新增套件并入 `broker_metrics` 两套件共 32 例）、`dialyzer`、`xref`、`release`。

## 与 ADR-016 的关系（amend / 兑现声明）

- **兑现**：ADR-016 §16.1「HTTP 暴露 / Prometheus / OpenTelemetry 统一留到 S6……届时只增加导出层（读 `snapshot/0`），不改计数点」。本 ADR 即该导出层，**不改任何计数点**、不增删任何键，只新增可选进程 + 一个只读访问器 `start_time_unix_nano/0`。
- **不改变**：ADR-016 其余条款（无外部依赖、热路径不埋点、禁止高基数、`persistent_term` 只在启动写一次）全部继续成立。
- **文档同步**：`docs/todo.md` #3 标为已交付；`docs/operations.md` §3.1 端点表、§3.2 指标、§8 告警说明补充可选 OTLP push；`docs/security.md` §12.6 第 6 条标为已交付。
