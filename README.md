# RelayGate

**面向流式场景的高性能 LLM 网关。** 业务方只对接一个 OpenAI 兼容接口，网关在背后负责多模型路由、token 级限流、故障转移、两级缓存和用量计费。

Java 21 · Spring WebFlux / Reactor Netty · Redis (Lua) · MySQL · Caffeine · Micrometer / Prometheus / Grafana

```
客户端 (OpenAI SDK / LangChain / curl)
        │  POST /v1/chat/completions  (stream / non-stream)
        ▼
┌──────────────────────────── RelayGate ─────────────────────────────┐
│ 鉴权 → 缓存(精确/语义) → 路由选择 → token 预扣(Redis Lua) → 上游调用      │
│                                     ▲              │ 首包前失败 → 换下一个  │
│      熔断器 + EWMA 延迟 ◄────────────┘              ▼                    │
│  结算 token ← 用量记录(异步批量写库) ← 指标 ← SSE 原样转发给客户端          │
└───────────────────────────────────────────────────────────────────┘
        │                    │                       │
   DeepSeek / 通义 /      Anthropic Claude       任意 OpenAI 兼容服务
   豆包 / Kimi            (协议自动转换)          (vLLM / Ollama ...)
```

## 功能

| 能力 | 实现要点 |
|---|---|
| **OpenAI 兼容 API** | `/v1/chat/completions`（流式 + 非流式）、`/v1/models`；请求以 JSON 树透传，未知字段不丢 |
| **多协议适配** | OpenAI 兼容厂商直连；Anthropic Messages API 双向转换（system、tool_use / tool_result、流式事件、stop_reason、usage） |
| **流式代理** | Netty 事件循环 + 逐帧 flush；客户端断开即取消上游请求；空闲超时由 Netty ReadTimeoutHandler 实现 |
| **故障转移** | 首包之前失败（连接失败、5xx、429、首 token 超时）自动换下一个部署；首包之后不切换，以错误事件结束 |
| **路由策略** | 加权随机（Efraimidis-Spirakis 无放回抽样）、最低延迟（EWMA(TTFT) × (1 + 在途请求数)） |
| **熔断** | 按部署计数的滑动窗口；半开状态只放行一个探测请求；400 / 422 这类"请求本身有错"的响应不计入 |
| **token 级限流** | 每租户 TPM + RPM 双令牌桶；请求前按估算值**预扣**，响应结束按真实 usage **多退少补**；Redis Lua 保证多节点原子性 |
| **两级缓存** | 精确缓存（规范化 JSON 的 SHA-256，按租户隔离）+ 语义缓存（只比对最后一条用户消息的向量相似度）；缓存命中也能以流式回放 |
| **用量计费** | 有界队列 + 单线程批量写 MySQL；队列满时丢弃并计数而不是拖慢请求；`/admin/usage` 按租户 × 模型对账 |
| **可观测** | Prometheus 指标（TTFT 直方图、在途请求、token/s、故障转移、熔断、缓存、限流）+ 预置 Grafana 看板 |
| **压测工具** | 自带 mock 上游（可配首包延迟 / 吐字速度 / 故障注入）和能测 TTFT 的流式压测器 |

## 快速开始

需要 JDK 21+ 和 Maven 3.9+。

```bash
mvn -DskipTests package

# 两个 mock 上游（模拟模型，首包 200ms，50 token/s）
PORT=9001 java -jar mock-upstream/target/relaygate-mock-upstream.jar &
PORT=9002 java -jar mock-upstream/target/relaygate-mock-upstream.jar &

# 网关（默认：本地限流 + H2 内存库，无需 Redis / MySQL）
java -jar gateway/target/relaygate-gateway.jar
```

```bash
# 流式
curl -N http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-relaygate-demo" -H "Content-Type: application/json" \
  -d '{"model":"mock-chat","stream":true,"stream_options":{"include_usage":true},
       "messages":[{"role":"user","content":"hello"}]}'

# 走 Anthropic 协议的上游，客户端拿到的仍是 OpenAI 格式
curl http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-relaygate-demo" -H "Content-Type: application/json" \
  -d '{"model":"mock-claude","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}'

# 模拟 mock-a 故障，观察故障转移和熔断
curl -X POST localhost:9001/mock/config -H "Content-Type: application/json" -d '{"failureRate":1.0}'
curl -H "Authorization: Bearer admin-change-me" localhost:8080/admin/deployments
```

任何 OpenAI SDK 都可以直接使用：

```python
from openai import OpenAI
client = OpenAI(base_url="http://localhost:8080/v1", api_key="sk-relaygate-demo")
for chunk in client.chat.completions.create(model="mock-chat", stream=True,
        messages=[{"role": "user", "content": "hello"}]):
    print(chunk.choices[0].delta.content or "", end="")
```

### 完整环境（Docker Compose）

```bash
cd deploy && docker compose up -d --build
```

启动网关、2 个 mock 上游、Redis（分布式限流）、MySQL（用量表）、Prometheus 和 Grafana。Grafana 在 http://localhost:3000 ，账号 admin / admin，看板名为 **RelayGate**。

### 接入真实模型

在 `application.yml` 的 `providers` 里填好 base-url 和 API key（或用环境变量 `DEEPSEEK_API_KEY` / `DASHSCOPE_API_KEY` / `ANTHROPIC_API_KEY`），再在 `models` 里把它们挂到一个别名下：

```yaml
models:
  - name: deepseek-chat              # 客户端使用的模型名
    strategy: least-latency          # weighted | least-latency
    deployments:
      - { provider: deepseek, model: deepseek-chat, weight: 3 }
      - { provider: qwen,     model: qwen-plus,     weight: 1 }   # DeepSeek 故障时自动切换
```

## 接口

| 接口 | 说明 |
|---|---|
| `POST /v1/chat/completions` | OpenAI 兼容。`Authorization: Bearer <租户 key>` |
| `GET /v1/models` | 已配置的模型别名 |
| `GET /admin/deployments` | 每个部署的熔断状态、在途数、EWMA TTFT、成功 / 失败数（admin key） |
| `GET /admin/usage?from=&to=` | 按租户 × 模型汇总的 token 用量（admin key） |
| `GET /actuator/prometheus` | 指标 |

请求头：`X-RelayGate-Cache: force | bypass`（默认只缓存 `temperature=0` 的请求）、`X-Request-Id`（透传，写入用量表）。
响应头：`X-RelayGate-Cache: SKIP | MISS | HIT | SEMANTIC_HIT`、`X-Request-Id`。

## 压测

压测方法、脚本和结果见 [docs/benchmark.md](docs/benchmark.md)。目前已有的是**单台笔记本上的本地结果**（200 并发流）：

| | TTFT p50 | TTFT p99 | 总耗时 p99 | 错误 |
|---|---|---|---|---|
| 直连 mock 上游 | 227.0 ms | 252.4 ms | 2233.3 ms | 0 |
| 经过 RelayGate（含 Redis Lua 限流） | 230.0 ms | 254.3 ms | 2235.5 ms | 0 |

网关在首 token 上的额外开销约 **2–3 ms**。更高并发的数据需要把压测机、网关和上游分开部署，步骤见压测文档。

压测过程中发现并修复了两个真实的性能问题（每个 chunk 一个定时器；`[DONE]` 处取消导致上游连接无法复用），分析过程写在 [docs/design.md](docs/design.md#7-压测中发现的两个问题)。

## 设计文档

[docs/design.md](docs/design.md) 讲每个关键设计的取舍，包括：

- 为什么网关内部统一走流式，以及"首包"为什么是故障转移的分界线
- 请求结束前不知道 token 数，限流怎么做（预扣 + 结算）
- 语义缓存的误命中风险怎么控制
- 计费为什么异步、队列满了怎么办

## 测试

```bash
mvn test
```

共 43 个测试：熔断器、路由、限流器（本地 + Redis Lua 原子性）、协议转换、聚合器、缓存键，以及基于假上游的端到端测试（流式透传、故障转移、首 token 超时、4xx 不重试、429、精确 / 语义缓存、客户端断开后按估算计费、上游连接复用的回归测试）。本机有 Redis（localhost:6379）时会额外运行 Redis 限流测试。

## 目录

```
gateway/         网关
  auth/          API key → 租户
  cache/         精确缓存、语义缓存、缓存键
  core/          请求主流程（ChatService）
  protocol/      OpenAI 协议模型、流式聚合、token 估算
  provider/      上游适配器（OpenAI 兼容、Anthropic 转换）
  ratelimit/     令牌桶（本地 / Redis Lua）
  routing/       路由策略、熔断器
  usage/         异步用量记录
  web/           路由、鉴权过滤器、错误处理
mock-upstream/   模拟上游（OpenAI / Anthropic / embeddings + 故障注入）
loadgen/         流式压测器（TTFT / 总耗时分位数）
deploy/          docker compose、Prometheus、Grafana 看板
bench/           压测脚本、系统调优脚本、结果
```

## 下一步

- 语义缓存多节点共享（Redis 向量检索或 Milvus），目前每个节点各自一份
- 配置热更新（租户、路由权重），目前改配置需要重启
- 用量事件改走 Kafka / RocketMQ，进程重启不丢
- `n > 1`、`/v1/embeddings` 代理
- 同一套逻辑的虚拟线程实现，与 Reactor 版本做对照压测
