# Distributed Email Notification Service

基于 Redis Streams 的分布式邮件消息通知服务。商品入库后，API 会把邮件通知事件写入 Redis Stream；多个 Worker 实例使用同一个 consumer group 并发消费，Redis 会把消息分配给不同机器上的消费者，从而支持多机部署和一定程度的高可用。

## 架构

```mermaid
flowchart LR
  Client[Client] --> API[Product API]
  API --> Store[(Redis product data)]
  API --> Stream[[Redis Stream: mail:notifications]]
  Stream --> W1[Email Worker A]
  Stream --> W2[Email Worker B]
  W1 --> SMTP[SMTP or JSON transport]
  W2 --> SMTP
  W1 --> DLQ[[Dead Letter Stream]]
  W2 --> DLQ
```

## 快速启动

1. 复制环境变量：

```bash
cp .env.example .env
```

2. 启动 Redis、API 和 Worker：

```bash
docker compose up --build
```

如需模拟多机 Worker：

```bash
docker compose up --scale worker=3
```

3. 创建商品入库并发送邮件通知：

```bash
curl -X POST http://localhost:3000/products/stock-in \
  -H "Content-Type: application/json" \
  -d "{\"sku\":\"SKU-001\",\"name\":\"Mechanical Keyboard\",\"quantity\":30,\"notifyEmails\":[\"ops@example.com\"]}"
```

4. 查看健康状态：

```bash
curl http://localhost:3000/health
```

默认没有配置 SMTP 时，Worker 使用 Nodemailer JSON transport，把邮件内容打印到日志，便于本地验证。

## 高可用设计点

- **消息持久化**：Redis Stream 保存邮件事件，Redis 开启 AOF。
- **分布式消费**：多个 Worker 共享 `MAIL_GROUP` consumer group，同一条消息只会分配给一个消费者。
- **失败重试**：发送失败时增加 retry 次数，未超过 `MAX_RETRY` 会重新入队。
- **死信队列**：超过重试上限的消息写入 `mail:notifications:dead-letter`。
- **幂等保护**：每条邮件任务使用 `messageId`，Worker 通过 Redis `SET NX` 防止重复发送。
- **Pending 回收**：Worker 会认领长时间未确认的 pending 消息，处理宕机消费者遗留任务。

## 主要接口

### POST `/products/stock-in`

商品入库并发布邮件通知。

```json
{
  "sku": "SKU-001",
  "name": "Mechanical Keyboard",
  "quantity": 30,
  "notifyEmails": ["ops@example.com"]
}
```

### GET `/products/:sku`

查询商品库存。

### GET `/health`

检查 API 与 Redis 状态。

## API 压力测试

项目提供了 `scripts/demo.js`，用于压测 `POST /products/stock-in` 接口。脚本基于 `autocannon` 发送请求，压测结束后会自动查询 Redis Stream、死信队列、pending 和 consumer group 状态，并把结果保存到 `reports/load-test-*.json`。

先确保 Redis、API 和 Worker 已启动：

```bash
docker compose up --build
```

运行默认压测，默认 `20` 个并发连接，持续 `30` 秒，使用固定 SKU：

```bash
npm run demo
```

自定义并发连接数和持续时间：

```bash
npm run demo -- 300 60
```

上面的命令表示使用 `300` 个并发连接，持续压测 `60` 秒。

使用随机 SKU，避免所有请求都写同一个商品 key：

```bash
npm run demo -- 300 60 random
```

使用固定 SKU，适合验证同一个商品高并发入库时库存是否准确：

```bash
npm run demo -- 300 60 fixed
```

脚本参数：

- 第 1 个参数：并发连接数，默认 `20`。
- 第 2 个参数：持续时间，单位秒，默认 `30`。
- 第 3 个参数：请求模式，支持 `fixed` 和 `random`，默认 `fixed`。

脚本输出和报告中的常用字段：

- `requests.average`：平均每秒完成请求数。
- `latency.p99`：99% 请求的响应时间。
- `errors` / `timeouts` / `non2xx`：错误、超时、非 2xx 响应数量。
- `redis.streamLength`：邮件通知 Stream 当前保存的消息数量。
- `redis.deadLetterLength`：死信队列长度。
- `redis.pending`：已被 Worker 读取但尚未确认的消息数量。
- `redis.groupInfo`：消费者组状态，重点关注 `lag` 和 `pending`。

压测前如果想清空 Redis 测试数据，可以执行：

```bash
docker exec -it distributedemailservice-redis-1 redis-cli FLUSHDB
```

## Worker 压力测试

项目提供了 `scripts/loadTestWorkers.js`，用于测试不同 Worker 数量下的 Redis Stream 消费能力。脚本会为每组 Worker 创建独立的测试 Stream 和 consumer group，先批量写入邮件任务，再启动指定数量的 Worker 消费，最后输出吞吐量并生成 JSON 报告。

先确保 Redis 已启动：

```bash
docker compose up -d redis
```

运行默认压测，分别测试 1、2、4 个 Worker：

```bash
npm run load:test
```

自定义消息量和 Worker 数量：

```bash
npm run load:test -- --messages 5000 --workers 1,2,4,8 --batch-size 100
```

模拟每封邮件发送耗时，例如每封 20ms：

```bash
npm run load:test -- --messages 2000 --workers 1,2,4 --mail-delay-ms 20
```

常用参数：

- `--messages <n>`：每组场景投递的邮件消息数，默认 `1000`。
- `--workers <list>`：要测试的 Worker 数量列表，默认 `1,2,4`。
- `--batch-size <n>`：Worker 每次从 Redis 拉取的批大小，默认 `50`。
- `--mail-delay-ms <n>`：模拟邮件发送耗时，默认 `0`，用于测试真实发送延迟下的扩展能力。
- `--json`：额外打印完整 JSON 结果。
- `--no-report`：不写入 `reports/*.json`。

输出中的 `consumeRatePerSecond` 表示 Worker 端实际消费处理速度，适合比较不同 Worker 数量下的处理能力。