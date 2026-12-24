# RelayGate 设计文档

这份文档讲每个关键设计**为什么这样做、考虑过什么替代方案**。代码里对应位置也有注释。

## 1. 请求生命周期

```
ChatHandler.completions
  └─ ChatService.chat
       ├─ ResponseCache.lookup          精确命中 → 直接回放；否则（可选）算 embedding 做语义查找
       └─ upstream()                    以下全部是惰性的 Flux，客户端订阅时才执行
            ├─ ModelRouter.plan         按策略排好候选部署，过滤掉熔断中的
            ├─ RateLimiter.acquire      预扣 估算prompt + max_tokens
            ├─ attempt(#1) ─失败且未发出任何 chunk─► attempt(#2) ─► ...
            │     └─ ProviderAdapter.stream   统一产出 OpenAI 格式的 chunk
            └─ doFinally → finish       结算 token、写用量、记指标、写缓存
```

整条链路是一个 `Flux<ChatChunk>`。客户端断开连接时 WebFlux 取消订阅，取消信号沿链路向上传播，WebClient 随即关闭上游请求，`doFinally` 仍然会执行，所以**断开的请求也会被正确结算**。

## 2. 流式代理

### 内部统一走流式

不论客户端要不要 `stream`，网关请求上游时一律 `stream: true` + `stream_options.include_usage: true`。非流式请求由 `ChunkAggregator` 把 chunk 拼成一个 `chat.completion`（包括按 index 合并 tool_calls 的参数片段）。

好处是只有一条代码路径：故障转移、TTFT 统计、token 结算、缓存写入对两种模式完全一致。代价是非流式请求多了一点聚合开销，相比模型生成时间可以忽略。

### "首包"是故障转移的分界线

- **首包之前**（连接失败、上游返回 5xx / 429、首 token 超时）：客户端什么都还没收到，换一个部署重试对它完全透明。
- **首包之后**：已经把半个回答发给了客户端，换上游会把两个不同的回答拼在一起。所以不切换，而是发一个 OpenAI 格式的 `error` 事件后结束流。

这个边界在代码里是 `attempt()` 中的 `emitted` 标志。

还有一个细节：首包之前的错误要能返回**正确的 HTTP 状态码**（429、502、503），而不是 `200` 加一个错误事件。WebFlux 的 `writeAndFlushWith` 内部用 `ChannelSendOperator` 推迟提交响应头，直到第一个元素到达；如果第一个信号就是错误，响应还没提交，`GatewayErrorHandler` 可以改写状态码和响应体。所以流式响应写的是 `ServerResponse.ok()`，客户端在全部上游都失败时拿到的却是 `502`，集成测试 `allDeploymentsDownReturns502BeforeCommittingTheStream` 验证了这一点。

### 超时

- **首 token 超时**（默认 30s）：每个请求一个 Reactor 定时器，只管第一个元素。
- **空闲超时**（默认 60s，两个 chunk 之间的最大间隔）：交给 Reactor Netty 的 `responseTimeout`，它在连接上挂一个 `ReadTimeoutHandler`，每次读到数据就重置，运行在连接自己的事件循环上。

最初的实现给每个 chunk 都设了一个 Reactor 定时器，压测时出了问题，见第 7 节。

### SSE 透传

对 OpenAI 兼容的上游，写给客户端的是**上游原始的 JSON 文本**（`ChatChunk.data`），不重新序列化；只解析一次用来取 delta 文本和 usage。响应以 `data: <json>\n\n` 原样写出并逐帧 flush，格式和 OpenAI 官方完全一致（Spring 自带的 SSE 编码器会写成 `data:` 不带空格，部分不规范的客户端解析不了）。

客户端没有要求 `include_usage` 时，网关会过滤掉上游最后那个只含 usage 的 chunk（网关自己需要它来计费，但不能改变客户端看到的协议行为）。

## 3. token 级限流

### 问题

LLM 请求的成本取决于 token 数，而输出 token 数要等响应结束才知道，限流必须在请求**发出之前**做决定。

### 方案：预扣 + 结算

1. 请求前预扣 `估算prompt + max_tokens`（没传 max_tokens 用默认 1024）。这是这次请求**最多**可能花的量，宁可多扣。
2. 响应结束后，用上游返回的真实 usage 算出差额，多退少补（`RateLimiter.adjust`）。
3. 上游没返回 usage（客户端中途断开），按已经收到的文本估算 completion token。

预扣值超过桶容量时按容量截断，否则一个超大请求永远无法通过。少补的情况会让余额变成负数（欠账），之后按速率补回来，效果上等于惩罚了下一段时间的请求。

### 双桶

每个租户两个令牌桶：TPM（每分钟 token）和 RPM（每分钟请求数），连续补充（不是固定窗口，没有窗口边界突刺）。两个都满足才放行，拒绝时返回 `429` 和 `Retry-After`（按缺口除以补充速率算出）。

### 分布式：Redis + Lua

多个网关节点共享额度，两个桶放在同一个 Redis hash 里，由 `token_bucket.lua` 一次性完成"补充 → 检查 → 扣减"。Redis 单线程执行脚本，天然原子，不会出现两个节点同时读到余额、各自扣减的竞态。`RedisRateLimiterTest.atomicUnderConcurrency` 用 32 个线程并发发 200 个请求，验证恰好放行 50 个。

几个细节：

- **时间由调用方传入**，脚本里不调用 `TIME`。老版本 Redis 不允许在非确定性命令之后写数据（影响主从复制），而且这样可以在测试里注入时钟。节点间的时钟偏差通过"时间戳只增不减"来容忍。
- **Redis 挂了怎么办**：默认 fail-open（放行并打告警日志），可配置为 fail-closed。对网关来说，全站不可用通常比短时间额度不精确更糟。
- **调用 Redis 的超时是 200ms**，限流本身不能成为延迟瓶颈。

### token 估算

`TokenEstimator`：CJK 字符 1 个算 1 token，其他字符约 4 个算 1 token。没有用 tiktoken 之类的精确分词器，原因是同一个模型别名后面可能是 DeepSeek、通义、Claude，它们的分词器各不相同，"精确"本身就不成立。估算只用于预扣，最终以上游 usage 为准。

## 4. 路由与熔断

### 加权随机

用 Efraimidis-Spirakis 算法：每个部署取 `key = U^(1/w)`（U 为 0 到 1 的均匀随机数），按 key 降序排列。这等价于**按权重无放回抽样**，一次得到完整的尝试顺序：第一个失败后，下一个仍然按权重选出。

### 最低延迟

分数 = `EWMA(TTFT) × (1 + 在途请求数)`，越小越优先。

- 只看延迟会把所有流量压到最快的那个部署上，把它压垮；乘上在途数后，负载会自然分散。
- 没有样本的部署分数为 0，会被优先尝试，新加入或刚恢复的部署因此能很快得到采样。

### 熔断器

`CircuitBreaker` 是一个基于计数的滑动窗口（默认最近 20 次调用，至少 5 次才判断，失败率 ≥ 50% 熔断，熔断 15 秒）。

- **半开状态只放一个探测请求**，探测成功才关闭，失败则重新熔断。避免下游刚恢复就被大量请求再次打垮。
- **什么算失败**：连接失败、超时、5xx、429、401/403/404（部署配置错误）算失败；400 / 413 / 422 是请求本身的问题，换哪个部署都一样，既**不计入熔断**，也**不触发故障转移**，原样返回给客户端。
- 客户端主动取消的请求不说明上游健康与否，如果它恰好是半开探测请求，会释放探测名额。

## 5. 缓存

### 精确缓存

缓存键 = SHA-256(租户 ID + 规范化后的请求 JSON)。规范化指递归按 key 排序，并去掉 `stream`、`stream_options`、`user` 等只影响传输方式、不影响回答的字段。

- **只缓存确定性请求**：默认只缓存 `temperature = 0` 的请求。对 `temperature > 0` 的请求做缓存会悄悄改变产品行为（用户期望每次回答不同），需要客户端用 `X-RelayGate-Cache: force` 主动开启。
- **按租户隔离**：相同的提示词在不同租户之间也不共享缓存，因为提示词和回答里可能有私有数据。
- **不缓存被截断的回答**（`finish_reason = length`）。

缓存的是完整的 `chat.completion`；流式请求命中时，由 `CompletionReplayer` 拆成 chunk 回放。

### 语义缓存

只比较**最后一条用户消息**的 embedding，其他所有内容（system prompt、历史轮次、tools、采样参数、模型）都进入**分区键**，必须完全一致。

如果把整段对话做 embedding，"system prompt 不同但用户问题相似"的两个请求可能会误命中，而 system prompt 不同时，正确答案往往完全不同。分区以后，相似度比较只发生在"上下文完全一致、只有用户问法不同"的请求之间，误命中的影响面小得多。

- 每个分区最多 1000 条，线性扫描余弦相似度。分区很小时，暴力扫描只需要微秒级，比维护 ANN 索引划算。分区大到几万条时再换向量数据库。
- embedding 调用失败或超时（1.5s）时降级为只用精确缓存，**缓存永远不能让请求失败**。
- 阈值默认 0.92。阈值越低命中率越高、误命中越多，要用真实流量的离线回放来定。

## 6. 用量计费与幂等写入

请求结束时由服务端生成一条带全局唯一 `event_id`（UUID）的 `UsageEvent`，放进一个有界的 `ArrayBlockingQueue`（非阻塞 `offer`），由单独一个写线程攒批（按条数或时间，默认 500 条 / 1 秒）用 JDBC batch 写 MySQL：

- **`event_id` 与 `request_id` 分离**：`event_id` 在事件构造时由服务端生成，在批量写入重试与重放中保持不变，通过数据库唯一约束 `uk_usage_event_id` 保证幂等去重；客户端传入的 `X-Request-Id` 仅用于链路跟踪，两次独立请求即便复用同一 `X-Request-Id` 也会因 `event_id` 不同而分别入库。
- **不用 `INSERT IGNORE`，按条保留部分提交与真实数据错误**：`UsageRepository.insertBatchDetailed` 多条正常路径在事务内执行快速批插；单条写入或触发 `DataIntegrityViolationException`（含 `DuplicateKeyException`）回滚后退化为逐条插入。逐条分支对任意运行期异常（包括瞬态数据库错误与重复核验查询失败）均按条记入 `failed` 而不丢弃本轮已确认的 `inserted` / `duplicates`，且仅在核实 `event_id` 确实存在时才计重复（避免自定义其他唯一键冲突被误判为重复事件）。`UsageRecorder.flush` 即时上报当轮确认的**新增**（`relaygate_usage_written_total`）和**重复**（`relaygate_usage_duplicated_total`），仅重试仍未确认的事件；重试耗尽后计入 `relaygate_usage_failed_total` / `relaygate_usage_dropped_total`（需注意：若因网络超时等模糊异常耗尽重试，该计数代表“放弃重试、提交结果未确认”，不排除数据库已实际落盘，需按 `event_id` 对账核实）。
- **旧表非破坏性迁移（区分自动幂等迁移与一次性手工 DDL）**：`schema-h2.sql` 与 `schema-mysql.sql` 将 `event_id` 唯一约束内嵌在 `CREATE TABLE IF NOT EXISTS` 中，避免在旧表启动阶段因缺少 `event_id` 列而报错；应用启动时由 `UsageSchemaMigrator`（幂等，可重复执行）按“加可空列 → 回填 `legacy-<id>` → 设 `NOT NULL` + 建唯一索引”自动升级旧表。仓库另提供 `gateway/src/main/resources/db/migrate-usage-event-id-mysql.sql`，该文件为面向 DBA 的**一次性手工 DDL 脚本**，不可重复执行。
- **不阻塞 Netty 事件循环**：JDBC 是阻塞的，绝不能在事件循环线程上调用；写入次数从 N 降到 N/batch。
- **边界声明（重要）**：完成 `event_id` 幂等去重解决的是“写库重试/已提交但调用方超时导致的重复记账”问题，**不等于可靠投递或真实扣款**。进程内有界队列满时仍会丢弃事件并计数，进程异常崩溃（如 `kill -9`）时内存队列中尚未刷盘的事件仍会丢失。多节点强可靠计费需要进一步引入持久化消息队列（Kafka / RocketMQ）与独立账务对账系统。

`/admin/usage` 直接对 `usage_log` 做聚合，提供按租户 × 模型的对账报表。

## 7. 压测中发现的两个问题

第一次在本机做 1000 并发流压测时，经过网关的 TTFT p50 从直连的 231ms 变成了 1354ms，还有 1209 个连接错误。排查出两个问题：

### 问题一：每个 chunk 一个定时器

最初的空闲超时写法是 `flux.timeout(firstTimeout, chunk -> Mono.delay(idleTimeout))`。看起来没问题，但它对**每个 chunk** 都会在 Reactor 的 parallel 调度器上新建一个 60 秒的定时任务，并取消上一个。1000 个流 × 每秒约 46 个 chunk ≈ 每秒 4.6 万次调度和取消。日志里的现象是：发往 Redis 的限流调用频繁超过 200ms 超时，而 Redis 本身很空闲，说明 parallel 调度器的线程被拖住了。

修复：首 token 超时保留一个定时器，chunk 之间的空闲超时交给 Reactor Netty 的 `responseTimeout`（连接上的 `ReadTimeoutHandler`，在事件循环内部重置，没有跨线程调度）。

### 问题二：在 `[DONE]` 处取消，导致上游连接无法复用

修复问题一后，压测期间机器上仍有约 6800 个到 mock 上游的 `TIME_WAIT` 连接。原因是适配器用 `takeWhile(data != "[DONE]")` 结束流：`takeWhile` 在看到 `[DONE]` 时会**取消**上游订阅，而这时 HTTP 响应体最后的 chunked 结束标记还没读完，Reactor Netty 只能关闭连接，不能放回连接池。结果每个请求都要重新做一次 TCP 握手。

修复：改成 `filter` 掉 `[DONE]`，让响应体自然读完。之后用连接池的 debug 日志确认，连续请求复用同一个本地端口。`GatewayIntegrationTest.reusesUpstreamConnectionsAcrossRequests` 是对应的回归测试：假上游统计 TCP 连接数，10 个连续请求之后新建连接数必须为 0（把 `takeWhile` 改回去，这个测试会失败）。

### 剩下的差距

两个问题都修复后，1000 并发时整机 CPU 仍是 100%，但 JFR 显示网关进程只占约 14%，其余被压测器和两个 mock 进程占用。也就是说，单台笔记本上剩下的差距来自机器本身，不来自网关。在 200 并发、机器不饱和的情况下，网关在首 token 上只增加 2–3ms。更高并发的数据必须分机测，见 [benchmark.md](benchmark.md)。

## 8. 已知限制

- 只支持 `n = 1`。
- 语义缓存在进程内，多节点不共享。
- 租户、路由配置改动需要重启。
- 用量队列在进程内，`kill -9` 会丢掉还没刷盘的事件（正常停机会先刷完）。
- Anthropic 的 thinking 内容块没有 OpenAI 对应字段，会被丢弃。
