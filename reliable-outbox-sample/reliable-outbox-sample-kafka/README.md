# reliable-outbox 使用示例（Kafka）

本示例按「下单」场景演示 `reliable-outbox` 的完整使用方式：

1. 订单与 Outbox 记录在同一个本地事务内写入；
2. 事务提交后立即投递到 Kafka；
3. 投递失败按退避策略重试，超过上限转为死信；
4. 死信可手动重放；
5. 应用重启或崩溃后，由扫描任务兜底投递未完成的消息；
6. 通过 Actuator 观察投递生命周期指标与 Outbox 健康状态。

示例使用 H2 内存库和本地 Docker Kafka，启动后即可通过 HTTP 接口操作和观察。

## 1. 前置条件

- JDK 17
- Maven 3.8+
- Docker（用于启动 Kafka）

## 2. 启动 Kafka

```bash
cd reliable-outbox-sample/reliable-outbox-sample-kafka
docker compose up -d
```

## 3. 构建并启动示例应用

在仓库根目录执行：

```bash
# 安装示例依赖的模块
mvn -q -pl reliable-outbox-sample/reliable-outbox-sample-kafka -am install -Dmaven.test.skip=true

# 启动应用
mvn -pl reliable-outbox-sample/reliable-outbox-sample-kafka spring-boot:run
```

应用启动在 `http://localhost:8080`，启动时执行 `schema.sql` 创建业务表 `t_order` 与 Outbox 表 `t_outbox`。

## 4. 下单并观察投递

提交订单：

```bash
curl -s -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"productId":"sku-1","quantity":2,"amount":19.90}'
```

返回示例（记下 `id`）：

```json
{"id":"7e434287afd7496db9a07c4efa5cf244","productId":"sku-1","quantity":2,"amount":19.90,"createdAt":"2026-11-20T23:02:30.341"}
```

依次查看订单、Outbox 状态和消费端收到的消息：

```bash
curl -s http://localhost:8080/orders/<orderId>
curl -s http://localhost:8080/outbox
curl -s http://localhost:8080/consumed
```

预期结果：

- `/outbox` 中该消息 `status` 为 `SENT`，表示已成功投递；
- `/consumed` 中能看到 `order-events` 的消息，说明端到端投递成功。

| 接口 | 说明 |
| --- | --- |
| `POST /orders` | 下单，事务内写订单与 Outbox |
| `GET /orders/{id}` | 查询订单 |
| `GET /outbox` | 查看最近 50 条 Outbox 记录 |
| `GET /consumed` | 查看示例消费端收到的消息 |
| `POST /outbox/{msgId}/replay` | 重放死信 |

## 5. 演示失败重试与死信重放

1. 停止 Kafka：

```bash
cd reliable-outbox-sample/reliable-outbox-sample-kafka
docker compose stop
```

2. 再次调用 `POST /orders` 下单。

3. 反复查看 `/outbox`：消息先处于 `PENDING`，`retryCount` 随重试增长，`lastError` 记录失败原因；超过 `max-count`（示例配置为 3）后变为 `DEAD`。

4. 恢复 Kafka：

```bash
docker compose start
```

5. 重放死信（`msgId` 取自 `/outbox`）：

```bash
curl -s -X POST http://localhost:8080/outbox/<msgId>/replay
```

6. 再次查看 `/outbox`，该消息变为 `SENT`；`/consumed` 中可以看到它。

## 6. 观察指标与健康检查（Micrometer）

示例已接入 `reliable-outbox-micrometer` 与 `spring-boot-starter-actuator`，并通过 `/actuator` 暴露
`health`、`metrics`。完成前面的下单步骤后，即可直接观察投递生命周期指标与 Outbox 健康状态。

| 关注点 | 接口 |
| --- | --- |
| 健康检查（含 `outbox` 组件） | `GET /actuator/health` |
| 指标列表 | `GET /actuator/metrics` |
| 单个指标详情 | `GET /actuator/metrics/{metric}` |

**计数器**（事件驱动，投递成功/失败即增长，无需调度）：

```bash
# 成功投递次数，可按标签过滤
curl -s 'http://localhost:8080/actuator/metrics/outbox.dispatched?tag=biz_code:order'
# 投递失败次数，可观察 retry_count 标签
curl -s 'http://localhost:8080/actuator/metrics/outbox.publish.failed?tag=biz_code:order'
# 转入死信的次数
curl -s 'http://localhost:8080/actuator/metrics/outbox.dead?tag=biz_code:order'
```

返回示例（`measurements[0].value` 为累计次数）：

```json
{"name":"outbox.dispatched","measurements":[{"statistic":"COUNT","value":1.0}],
 "availableTags":[{"tag":"biz_code","values":["order"]},{"tag":"topic","values":["order-events"]}]}
```

下单成功后 `outbox.dispatched` 至少为 1；执行第 5 步「停 Kafka → 下单」时，可看到
`outbox.publish.failed` 随重试增长，耗尽重试后 `outbox.dead` 变为 1。

**状态量规**（读取缓存快照，由示例的 `sample.outbox.stats-interval-ms`＝1000ms 周期刷新）：

```bash
# 各状态行数（标签过滤用冒号 key:value）
curl -s 'http://localhost:8080/actuator/metrics/outbox.messages?tag=status:sent'
curl -s 'http://localhost:8080/actuator/metrics/outbox.messages?tag=status:pending'
curl -s 'http://localhost:8080/actuator/metrics/outbox.messages?tag=status:dead'
# PENDING 最长滞留秒数
curl -s 'http://localhost:8080/actuator/metrics/outbox.pending.oldest.age.seconds'
# 按 retry_count 的 PENDING 分布（示例 retry-buckets 默认 10）
curl -s 'http://localhost:8080/actuator/metrics/outbox.pending.retries?tag=retry_count:0'
```

**健康检查**（示例已开启 `reliable-outbox.monitoring.health.enabled`）：

```bash
curl -s http://localhost:8080/actuator/health
```

返回中 `components.outbox` 反映 Outbox 状态：

- 首次刷新前为 `UNKNOWN`；
- 最旧 PENDING 滞留超过 `health.oldest-pending-threshold`（默认 5m），或快照超过
  `health.stale-threshold`（默认 60s）未刷新时为 `DEGRADED`；
- 否则为 `UP`。

明细包含 `pending`、`sent`、`dead`、`oldestPendingAgeSeconds`、`refreshedAt`；DEAD 仅作明细暴露，
不参与健康判定。

如需关闭：`reliable-outbox.monitoring.enabled=false` 关闭整个 Micrometer 集成，
`reliable-outbox.monitoring.health.enabled=false` 仅关闭健康检查。

## 7. 代码导读

| 关注点 | 位置 |
| --- | --- |
| 事务内写业务数据与 Outbox | `reliable-outbox-sample-common/.../service/OrderService.java` |
| 事务提交后投递、扫描兜底 | `OrderService` 调用 `messageClient.sendInTransaction`，`OutboxJobs` 定时调用 `messageScanner.scan()` |
| Outbox 查看与死信重放 | `reliable-outbox-sample-common/.../web/OutboxController.java` |
| Kafka 消费端 | `reliable-outbox-sample-kafka/.../OrderEventListener.java` |
| 指标与健康检查接入 | pom 引入 `reliable-outbox-micrometer` 与 `spring-boot-starter-actuator`；`application.yml` 开启 `management` 与 `monitoring.health.enabled`；`OutboxJobs.refreshStats()` 周期刷新量规快照 |

订阅消息时使用 Kafka 消息头 `outbox-msg-id` 作为消费端幂等键：投递语义为至少一次，消费端需要按该键去重。

示例为便于观察，调小了 `initial-grace`、`lease-duration` 和重试间隔，配置见 `reliable-outbox-sample-kafka/src/main/resources/application.yml`。

## 8. 运行测试

```bash
mvn -pl reliable-outbox-sample/reliable-outbox-sample-kafka test
```

测试使用 stub `MessagePublisher` 替换 Kafka 适配器，无需启动 Broker，验证下单后订单与 Outbox 记录落库并最终标记 `SENT`。
