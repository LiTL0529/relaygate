# 压测

## 测什么

1. **网关的额外开销**：同样的负载，直连 mock 上游与经过网关各跑一次，比较首 token 时间（TTFT）和总耗时的分位数。
2. **容量**：并发流数逐级上升，记录在错误率和 TTFT p99 可接受时，单个网关实例能撑住的最大并发流数和 chunk 吞吐。
3. **限流精度**：配置一个租户 TPM，用超过它的负载去打，统计实际放行的 token/分钟与配置值的偏差。

## 为什么用 mock 上游

真实模型接口按 token 收费、自带限流，响应时间波动大，压出来的数字主要反映上游，而不是网关。`mock-upstream` 可以配置：

| 环境变量 / `POST /mock/config` 字段 | 含义 | 默认 |
|---|---|---|
| `MOCK_TTFT_MS` / `ttftMs` | 首帧延迟（含开头空 role 帧） | 200 |
| `MOCK_JITTER_MS` / `jitterMs` | 首帧随机抖动 | 50 |
| `MOCK_FIRST_CONTENT_DELAY_MS` / `firstContentDelayMs` | 角色帧之后到首个正文 chunk 的额外延迟 | 0 |
| `MOCK_TOKENS_PER_SECOND` / `tokensPerSecond` | 吐字速度 | 50 |
| `MOCK_OUTPUT_TOKENS` / `outputTokens` | 每次回答的 token 数 | 100 |
| `MOCK_TOKENS_PER_CHUNK` / `tokensPerChunk` | 每个 SSE chunk 打包几个 token | 1 |
| `MOCK_FAILURE_RATE` / `failureRate` | 首包前故障注入概率 | 0 |

默认参数下每个请求约 2.2 秒、103 个 SSE 帧（角色帧 + 100 个 token 帧 + 结束帧 + usage 帧），接近真实模型的流式体验。

## 为什么自己写压测器

wrk、ab、k6 的 http 模块把响应当成一个整体，测不到 TTFT，维持上万条长连接的成本也高。`loadgen` 用 JDK HttpClient + 虚拟线程，每个并发一个虚拟线程，闭环发请求、按 JSON 解析每条 SSE `data:` 帧，并分别记录：

- `firstFrame`：从发出请求到第一个合法 SSE JSON 帧（含空 `role` 帧）
- `TTFT`：到第一个非空 `choices[0].delta.content`（单列有效样本数 `ttftSamples`；纯工具调用等无正文响应计入 `noContentSamples`，**不用总耗时代替 TTFT**）
- `firstTool`：到第一个非空 `choices[0].delta.tool_calls` 增量
- `total`：读完整个响应流到 EOF 的总耗时
- 流内包含顶层 `error` 对象、非法 JSON、缺少 `finish_reason` 或缺少 `[DONE]` 均计为错误（`stream_error` / `invalid_json` / `incomplete_stream`），不计入成功数和延迟分位数

```bash
java -jar loadgen/target/relaygate-loadgen.jar --url http://<gateway>:8080/v1/chat/completions \
     --model mock-a-only --concurrency 2000 --duration 60s --rampup 15s --out result.json
```

`--temperature` 默认 0.7，所以压测请求不会命中缓存。

## 本地结果（单台笔记本，仅供参考）

环境：Windows 11，20 逻辑核，JDK 25；压测器、网关、两个 mock、Redis 都在同一台机器上。网关使用 Redis 限流（每个请求一次 Lua 预扣 + 一次结算）。

**200 并发流，30 秒**（原始数据见 `bench/results/`）：

| | 请求数 | 错误 | chunks/s | TTFT p50 | TTFT p90 | TTFT p99 | 总耗时 p50 | 总耗时 p99 |
|---|---|---|---|---|---|---|---|---|
| 直连 mock | 2686 | 0 | 9222 | 227.0 ms | 247.3 ms | 252.4 ms | 2207.8 ms | 2233.3 ms |
| 经过网关 | 2686 | 0 | 9222 | 230.0 ms | 249.5 ms | 254.3 ms | 2211.1 ms | 2235.5 ms |

网关在首 token 上增加约 2–3 ms（p50 / p90 / p99 都是这个量级），吞吐与直连完全一致。这部分开销包括鉴权、Redis Lua 往返、路由、上游连接池取连接和 SSE 重新分帧。

**1000 并发流**：本机 CPU 打满（JFR 显示网关进程约占 14%，其余被压测器和 mock 占用），这时的数字反映的是机器而不是网关，不具参考价值。这一轮压测发现并修复了两个性能问题，见 [design.md 第 7 节](design.md#7-压测中发现的两个问题)。

## 在云服务器上压测（推荐步骤）

至少两台机器，最好三台，同一个内网 / 可用区：

| 机器 | 运行 |
|---|---|
| A | 网关（`java -jar relaygate-gateway.jar`），Redis |
| B | mock-upstream（9001、9002 两个实例） |
| C（可选） | loadgen；没有 C 的话放在 B 上，但要注意 B 的 CPU 不能先满 |

1. 两台机器都执行 `sudo ./bench/tune-linux.sh`，重新登录使 `ulimit -n` 生效。
2. 机器 A 启动网关，让它把请求发到 B 上的 mock：

   ```bash
   MOCK_A_HOST=<B内网IP> MOCK_B_HOST=<B内网IP> java -Xms4g -Xmx4g -jar relaygate-gateway.jar \
       --relaygate.rate-limit.backend=redis
   ```

3. 在压测机上跑矩阵（每个并发级别先直连、再走网关）：

   ```bash
   GATEWAY=http://<A>:8080 MOCK=http://<B>:9001 LEVELS="1000 2000 5000 10000" ./bench/run-matrix.sh
   ```

4. 压测期间打开 Grafana（或直接看 `/actuator/prometheus`），记录网关进程的 CPU、堆内存、GC 停顿、在途请求数。
5. 把 `bench/results/<时间戳>/` 下的 JSON 填进下面的表。

| 并发流 | 直连 TTFT p99 | 网关 TTFT p99 | 额外开销 | 网关 chunks/s | 错误率 | 网关 CPU |
|---|---|---|---|---|---|---|
| 1000 | | | | | | |
| 2000 | | | | | | |
| 5000 | | | | | | |
| 10000 | | | | | | |

## 限流精度测试

```bash
# 给 small-team 配的是 tpm: 2000, rpm: 20
java -jar loadgen/target/relaygate-loadgen.jar --key sk-relaygate-small --model mock-a-only \
     --concurrency 20 --duration 120s --max-tokens 50
curl -H "Authorization: Bearer admin-change-me" "http://localhost:8080/admin/usage"
```

实际放行量（`/admin/usage` 中的请求数和 prompt + completion token，除以分钟数）不应超过配置：每分钟 20 个请求、2000 个 token，哪个先到以哪个为准；被拒绝的请求数见压测器输出的 `http_429`。
