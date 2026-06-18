# API 通知系统设计与实现

这是一个面向 AI Coding 作业的 API 通知系统 MVP。它的定位不是简单 HTTP proxy，也不是通用工作流平台，而是一个内部异步 HTTP 通知投递中间件：业务系统把要通知外部供应商的 HTTP 请求提交进来，本系统先持久化，再由后台 Worker 异步投递、失败重试、记录历史，并支持状态查询和人工重放。

## 1. 问题理解

企业内部有多个业务系统会在关键事件发生时通知外部 HTTP API，例如：

- 用户从第三方广告渠道注册成功后，通知广告系统。
- 用户订阅付款成功后，通知 CRM 系统更新 Contact 状态。
- 用户购买商品后，通知库存系统变更库存。

这些外部供应商 API 的请求地址、Header、Body 格式都不同，并且外部系统可能出现超时、限流、5xx、网络失败或长期不可用。

业务系统本身不需要同步拿到外部 API 的返回结果。它真正需要的是：

> 我已经发生了一个业务事件，请帮我尽可能可靠地把通知送到外部系统，不要让外部 API 的不稳定拖慢我的主业务链路。

所以第一版系统的核心目标是：

- 接收业务系统提交的通知任务。
- 在返回前持久化通知任务，避免进程崩溃导致任务丢失。
- 异步调用外部 HTTP API，不阻塞业务系统。
- 支持多个 Worker 周期性拉取任务并投递。
- 使用 Redis 调度锁避免多个 Worker 同时占据同一批任务。
- 对失败通知做固定次数重试。
- 超过重试次数后标记为最终失败。
- 支持查询通知状态和投递历史。
- 支持人工重放失败通知。
- 支持创建幂等，避免同一通知被重复创建。
- 提供一个 provider adapter 示例，说明未来如何适配不同供应商格式。

## 2. 系统边界

本系统解决的是外部 HTTP 通知的可靠投递问题：

- 统一接收通知请求。
- 标准化 HTTP 请求结构。
- 记录通知任务状态。
- 异步投递外部 API。
- 失败后重试。
- Worker 异常后恢复卡住的任务。
- 查询投递结果。
- 人工 replay 失败任务。

第一版明确不解决：

- 不保证 exactly-once。
- 不做复杂业务编排。
- 不做通用任务流平台。
- 不做完整后台管理 UI。
- 不做完整认证和权限系统。
- 不做动态模板引擎。
- 不做 provider 级限流、熔断和配额。
- 不引入 Celery、RabbitMQ、Kafka 等消息队列。
- 不把外部 API 的返回值同步返回给业务系统。
- 不负责判断业务语义，例如“付款成功后 CRM 应该变成什么状态”仍由业务系统或 provider adapter 决定。

这些不做不是遗漏，而是为了让第一版聚焦在可靠投递核心链路上。

## 3. 整体架构

### 架构图

```mermaid
flowchart LR
    business["业务系统<br/>Billing / Ads / Order"]
    api["FastAPI API Server<br/>durable accept"]
    providerApi["Provider Adapter<br/>provider + event_type -> HTTP request"]
    db[("PostgreSQL<br/>notifications<br/>notification_jobs")]
    redis[("Redis<br/>scheduler lock")]
    worker1["Delivery Worker A"]
    worker2["Delivery Worker B"]
    external["外部 HTTP Provider<br/>CRM / Ads / Inventory"]

    business -->|"POST /notifications<br/>直传 HTTP 请求"| api
    business -->|"POST /provider-notifications<br/>业务事件请求"| providerApi
    providerApi -->|"转换成标准 HTTP 请求"| api

    api -->|"校验、幂等、写入任务<br/>返回 202 Accepted"| db

    worker1 -->|"尝试获取<br/>notification:scheduler:lock"| redis
    worker2 -->|"尝试获取<br/>notification:scheduler:lock"| redis

    redis -->|"短时间串行化 batch claim"| worker1
    redis -->|"短时间串行化 batch claim"| worker2

    worker1 -->|"扫描 due tasks<br/>claim 一批任务"| db
    worker2 -->|"扫描 due tasks<br/>claim 一批任务"| db

    worker1 -->|"释放 Redis 锁后<br/>并发 HTTP 投递"| external
    worker2 -->|"释放 Redis 锁后<br/>并发 HTTP 投递"| external

    external -->|"2xx / non-2xx / timeout"| worker1
    external -->|"2xx / non-2xx / timeout"| worker2

    worker1 -->|"写入 job history<br/>更新 succeeded / retrying / failed"| db
    worker2 -->|"写入 job history<br/>更新 succeeded / retrying / failed"| db
```

### 文本版流程

```text
业务系统
  |
  | POST /notifications
  | POST /provider-notifications
  v
FastAPI API Server
  |
  | 校验请求、计算幂等指纹、写入通知任务
  v
Database
  - notifications
  - notification_jobs
  ^
  |
多个 Delivery Worker 周期性扫描 due tasks
  |
  | Redis scheduler lock 只保护批量 claim 阶段
  v
Redis
  - notification:scheduler:lock
  |
  | claim 一批任务后释放锁，再并发投递
  v
外部 HTTP Provider
```

API 层只做 durable accept：

1. 校验请求。
2. 生成幂等指纹。
3. 写入 `notifications` 表。
4. 返回 `202 Accepted`。

API 层不调用外部供应商 API，也不等待投递结果。

Worker 层负责异步投递。多个 Worker 可以同时运行，但它们在“批量占据任务”这个短阶段需要通过 Redis 调度锁串行化。任务被成功标记为 `delivering` 后，Worker 立即释放 Redis 锁，然后再并发执行 HTTP 投递。

## 4. 为什么使用 Redis 调度锁

这个系统使用 Redis 作为 scheduler lock，不把 Redis 当消息队列。

Redis key：

```text
notification:scheduler:lock
```

value：

```text
{worker_id}:{uuid_token}
```

TTL：

```text
5-10 seconds
```

设计重点：

- Redis 锁只保护“查一批任务并标记为 delivering”这个阶段。
- Redis 锁不覆盖外部 HTTP 投递阶段。
- 释放锁时需要 compare-and-delete，避免误删其他 Worker 的锁。
- DB 仍然是任务状态和投递历史的唯一事实来源。

Worker 流程：

```text
1. Worker 尝试获取 Redis scheduler lock
2. 获取失败：短暂等待，下一轮再试
3. 获取成功：恢复超时的 delivering 任务
4. 查询一批到期任务
5. 批量更新为 delivering，写入 worker_id 和 locked_until
6. DB commit 成功后释放 Redis lock
7. 并发投递自己成功 claim 的任务
8. 根据结果更新为 succeeded / retrying / failed
```

这样做的原因：

- 多个 Worker 不会同时占据同一批 pending 任务。
- 任务执行阶段仍然可以并行。
- 不强依赖某个数据库的行锁语法。
- 比一开始引入 MQ 更轻，适合作业 MVP。

代价：

- 批量 claim 阶段短暂串行。
- 多一个 Redis 依赖。
- 需要处理 Redis 锁和 DB 状态之间的边界。

## 5. 数据模型

### notifications

`notifications` 是每条业务通知的主记录，也是当前状态的事实来源。

核心字段：

```text
id
caller
provider
event_type
dedup_key
dedup_fingerprint

url
method
headers
body

status
attempt_count
max_retries
next_attempt_at

worker_id
locked_until
last_error

created_at
updated_at
succeeded_at
failed_at
```

状态：

```text
pending     已接收，等待第一次投递
delivering  已被 Worker 占据，正在投递
retrying    投递失败，等待下一次重试
succeeded   外部 API 返回 2xx
failed      重试预算耗尽，最终失败
```

关键约束和索引：

```text
unique(caller, dedup_fingerprint)
index(status, next_attempt_at, created_at)
```

### notification_jobs

`notification_jobs` 记录每一次实际投递尝试。

核心字段：

```text
id
notification_id
job_no
worker_id
status
request_started_at
request_finished_at
duration_ms
response_status
response_body_excerpt
error_type
error_message
created_at
```

一条 `notification` 可以有多条 `notification_jobs`。人工 replay 不删除历史 jobs，这样可以保留完整排查信息。

## 6. 幂等设计

系统支持创建幂等，避免业务系统重复提交导致创建多条通知。

唯一约束：

```text
unique(caller, dedup_fingerprint)
```

如果业务方传 `dedup_key`：

```text
dedup_fingerprint = hash(caller + dedup_key)
```

如果业务方没有传 `dedup_key`：

```text
dedup_fingerprint = hash(caller + method + url + canonical_headers + canonical_body)
```

这个设计的判断是：

- 系统提供默认去重能力。
- 业务方如果知道更准确的业务事件 ID，可以传 `dedup_key`。
- 默认 fingerprint 只能判断“完全相同请求重复提交”，不能理解业务语义。

## 7. 投递语义

第一版选择：

```text
At-least-once delivery
```

原因是外部 HTTP 调用存在不可判定状态：

```text
Worker 发出 HTTP 请求
外部系统已经处理成功
但响应在网络中丢失，或者 Worker 超时
```

此时系统无法知道外部系统到底有没有处理成功。如果不重试，可能丢通知；如果重试，可能重复通知。

所以第一版不承诺 exactly-once，而是选择 at-least-once，并通过以下方式降低重复投递影响：

- 提供稳定的 `notification_id`。
- 提供稳定的幂等指纹。
- 要求外部系统或 provider adapter 尽可能按幂等键处理重复请求。

## 8. 失败处理与重试

成功判定：

```text
HTTP 2xx = succeeded
非 2xx = failed attempt
网络错误 = failed attempt
请求超时 = failed attempt
```

第一版不把 3xx 当成功，因为重定向通常意味着供应商地址或调用方式需要检查。

重试策略：

```text
首次投递失败：1 分钟后重试
第 2 次失败：5 分钟后重试
第 3 次失败：15 分钟后重试
第 4 次失败：1 小时后重试
第 5 次失败：3 小时后重试
第 6 次失败：标记 failed
```

第一版不允许调用方自定义重试策略。这样可以避免业务系统随意设置重试次数或重试间隔，导致系统行为不可控，甚至打爆外部供应商。

## 9. Worker 崩溃恢复

Worker claim 任务时会设置：

```text
status = delivering
worker_id = current_worker_id
locked_until = now + delivery_lease_seconds
```

`locked_until` 是一次投递尝试的执行租约超时时间，由系统配置生成，不由业务方传入。

例如：

```text
http_timeout_seconds = 10
delivery_lease_seconds = 60
```

如果 Worker 崩溃，任务可能卡在：

```text
status = delivering
worker_id = worker-A
locked_until < now
```

下一轮拿到 Redis scheduler lock 的 Worker 会先恢复这类任务：

```text
delivering -> retrying
next_attempt_at = now
worker_id = null
locked_until = null
last_error = "delivery lease expired"
```

这可能导致重复投递。例如 Worker 已经把 HTTP 请求发出去了，但在更新 DB 前崩溃。恢复后系统会重新投递。这是 at-least-once 语义的一部分。

## 10. Provider Adapter 设计

底层投递核心只认识标准 HTTP 请求：

```text
url
method
headers
body
```

Provider adapter 是上层转换层：

```text
provider + event_type + payload
        |
        v
adapter
        |
        v
standard HTTP request
        |
        v
delivery core
```

MVP 主入口是直传 HTTP 请求：

```http
POST /notifications
```

同时提供一个很小的 provider 示例：

```http
POST /provider-notifications
```

示例：

```json
{
  "caller": "billing-service",
  "provider": "crm",
  "event_type": "contact_paid",
  "dedup_key": "payment_123_crm_contact_paid",
  "payload": {
    "contact_id": "c_001",
    "payment_id": "payment_123"
  }
}
```

转换后复用同一套 delivery core：

```json
{
  "url": "https://crm.example.com/contact/update",
  "method": "POST",
  "headers": {
    "Content-Type": "application/json"
  },
  "body": {
    "contact_id": "c_001",
    "status": "paid",
    "source_payment_id": "payment_123"
  }
}
```

Provider adapter 不负责重试、状态机、幂等或 Worker 调度，只负责业务语义到标准 HTTP 请求的转换。

## 11. API 草案

### 创建直传通知

```http
POST /notifications
```

请求：

```json
{
  "caller": "billing-service",
  "dedup_key": "payment_123_crm_contact_paid",
  "url": "https://crm.example.com/contact/update",
  "method": "POST",
  "headers": {
    "Content-Type": "application/json"
  },
  "body": {
    "contact_id": "c_001",
    "status": "paid"
  }
}
```

返回：

```json
{
  "notification_id": "2b5df6a0-1d19-4f4b-a364-9a2ef1c4a001",
  "status": "pending",
  "duplicated": false
}
```

重复提交返回已有通知：

```json
{
  "notification_id": "2b5df6a0-1d19-4f4b-a364-9a2ef1c4a001",
  "status": "pending",
  "duplicated": true
}
```

### 创建 Provider 通知

```http
POST /provider-notifications
```

目前实现了一个示例：

```text
provider = crm
event_type = contact_paid
```

它会把业务 payload 转成标准 HTTP 请求，然后复用 `/notifications` 的核心创建逻辑。

### 查询通知状态

```http
GET /notifications/{id}
```

返回当前状态、投递次数、下一次重试时间和最后错误。

### 查询投递历史

```http
GET /notifications/{id}/jobs
```

返回每次投递尝试。

### 重放失败通知

```http
POST /notifications/{id}/replay
```

只允许 replay `failed` 状态的通知。

Replay 行为：

- 保留历史 `notification_jobs`。
- 重置 `attempt_count = 0`。
- 设置 `status = pending`。
- 设置 `next_attempt_at = now`。
- 清空 `worker_id`、`locked_until`、`failed_at`、`last_error`。

## 12. 技术栈

- Python 3.11+
- FastAPI
- SQLAlchemy asyncio
- PostgreSQL
- Redis
- httpx
- Pydantic Settings
- pytest / pytest-asyncio
- respx
- fakeredis

第一版使用 PostgreSQL 作为任务状态和投递历史的事实来源。Redis 只做调度锁，不保存任务事实状态。

## 13. 本地运行

安装依赖：

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

启动本地依赖：

```bash
docker compose up -d
cp .env.example .env
```

启动 API：

```bash
uvicorn app.main:app --reload
```

另开一个终端启动 Worker：

```bash
source .venv/bin/activate
python -m app.worker
```

创建一条通知：

```bash
curl -X POST http://localhost:8000/notifications \
  -H 'Content-Type: application/json' \
  -d '{
    "caller": "billing-service",
    "dedup_key": "payment_123_crm_contact_paid",
    "url": "https://crm.example.com/contact/update",
    "method": "POST",
    "headers": {"Content-Type": "application/json"},
    "body": {"contact_id": "c_001", "status": "paid"}
  }'
```

创建一条 provider adapter 通知：

```bash
curl -X POST http://localhost:8000/provider-notifications \
  -H 'Content-Type: application/json' \
  -d '{
    "caller": "billing-service",
    "provider": "crm",
    "event_type": "contact_paid",
    "dedup_key": "payment_123_crm_contact_paid",
    "payload": {
      "contact_id": "c_001",
      "payment_id": "payment_123"
    }
  }'
```

运行测试：

```bash
pytest
```

## 14. 代码结构

```text
app/
  config.py       环境配置
  db.py           async engine / session / schema init
  delivery.py     单条通知的 HTTP 投递逻辑
  fingerprint.py  幂等指纹生成
  lock.py         Redis scheduler lock
  main.py         FastAPI 路由
  models.py       SQLAlchemy 模型
  providers.py    provider adapter 示例
  repository.py   DB 读写、claim、replay、状态更新
  retry.py        固定重试策略
  schemas.py      API request / response schema
  worker.py       Worker poll loop

tests/
  test_api.py
  test_delivery.py
  test_fingerprint.py
  test_lock.py
  test_models.py
  test_providers.py
  test_repository.py
  test_retry.py
  test_worker.py
```

## 15. 测试策略

单元测试：

- 幂等 fingerprint 生成。
- retry backoff 计算。
- provider adapter 转换。
- Redis scheduler lock acquire/release。

Repository 测试：

- 创建通知。
- 重复创建返回已有通知。
- claim due notifications。
- 恢复 expired delivering 任务。
- replay failed notification。

API 测试：

- `POST /notifications` 返回 202。
- 重复提交返回同一个 `notification_id`。
- `POST /provider-notifications` 复用 adapter。
- `GET /notifications/{id}` 返回状态。
- 不存在的 notification 返回 404。
- `GET /notifications/{id}/jobs` 返回投递历史。
- `POST /notifications/{id}/replay` 重置失败任务。

Delivery / Worker 测试：

- 2xx 响应标记 succeeded。
- 非 2xx 响应进入 retrying。
- 重试预算耗尽后进入 failed。
- Worker 使用 Redis lock claim 一批任务。
- 并发投递时每个任务使用独立 DB session，避免共享 `AsyncSession`。

## 16. 未来演进

如果流量或复杂度增长，可以按阶段演进。

### 调度分片

从一把全局调度锁：

```text
notification:scheduler:lock
```

演进为：

```text
notification:scheduler:lock:{provider}
notification:scheduler:lock:{shard_id}
```

这样可以提高 claim 阶段并发。

### Provider 级策略

未来可以按 provider 配置：

- timeout
- max_retries
- rate limit
- circuit breaker
- allowed headers
- auth strategy

### 消息队列

如果 DB polling 成为瓶颈，再引入 Celery、RabbitMQ 或 Kafka。即使引入 MQ，`notifications` 表仍然保留为状态和审计来源。

### Outbox Pattern

如果未来 API 接收和异步分发分离，可以增加 outbox，保证 DB 写入和异步发布的一致性。

### 管理后台

未来可以增加后台，用于：

- 查看 failed 通知。
- 按 provider 筛选错误。
- 手动 replay。
- 查看 provider 错误率和投递延迟。

## 17. AI 使用说明

本作业允许使用 AI。我的使用方式是：让 AI 帮助分析需求、比较方案、暴露边界问题，但关键架构选择由我根据题目目标和工程取舍决定。

AI 主要帮助了这些部分：

- 从 PDF 中提取并梳理作业要求。
- 将问题抽象为“内部异步 HTTP 通知投递中间件”。
- 区分同步接收和异步投递边界。
- 对比消息队列、纯 DB polling、DB + Redis scheduler lock 几种方案。
- 解释 at-least-once 和 exactly-once 的差异。
- 帮助识别 Worker 崩溃恢复、幂等、retry、replay 等可靠性问题。
- 帮助把方案整理成 design spec 和 implementation plan。

AI 建议但没有采纳的方案：

- 一开始就使用 Celery / RabbitMQ / Kafka。原因：这会引入更多基础设施和 outbox 一致性问题，容易把作业重点从工程判断变成组件堆叠。
- 承诺 exactly-once。原因：外部 HTTP API 无法可靠提供 exactly-once，超时场景下无法判断对方是否已经处理。
- 做通用动态模板引擎。原因：模板引擎会带来安全、调试和版本管理复杂度。第一版只做一个 provider adapter 示例。
- 让调用方自定义复杂重试策略。原因：调用方乱配重试可能导致系统行为不可控，也可能给外部供应商造成压力。
- 只靠数据库行锁 claim 任务。原因：虽然可行，但会更绑定具体数据库能力。最终选择 Redis scheduler lock 来保护批量 claim 阶段，DB 仍然作为事实来源。

我自己做出的关键决策：

- 系统定位为“异步通知投递中间件”，不是通用任务平台。
- API 层只做 durable accept，不调用外部供应商。
- 投递语义选择 at-least-once。
- 使用 `notifications` 和 `notification_jobs` 两张核心表。
- 使用 Redis scheduler lock 占据一批任务，但只锁 claim 阶段，不锁 HTTP 执行阶段。
- 使用 `locked_until` 作为执行租约超时时间，处理 Worker 崩溃后任务卡住的问题。
- Provider adapter 只作为标准 HTTP 请求的上层转换，不参与可靠性逻辑。
- 第一版不引入 MQ，未来等 DB polling 成为瓶颈后再演进。

更完整的 AI 使用记录见 [AI_USAGE.md](AI_USAGE.md)。

## 18. 当前项目文档

- 设计文档：[docs/superpowers/specs/2026-06-17-notification-delivery-design.md](docs/superpowers/specs/2026-06-17-notification-delivery-design.md)
- 实现计划：[docs/superpowers/plans/2026-06-17-notification-delivery-implementation.md](docs/superpowers/plans/2026-06-17-notification-delivery-implementation.md)
