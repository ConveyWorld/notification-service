# Enterprise Kafka + Firebase Notification System

## Architecture

```
REST Client
    │
    ▼
[notification-producer :8080]
    │  POST /api/v1/notifications/send
    │
    ▼ Kafka Topic: notification-events (6 partitions)
    │
    ▼
[notification-consumer :8081]
    │  @KafkaListener (concurrency=3)
    │  Retry (exponential backoff) → DLT on failure
    │
    ▼
[Firebase Cloud Messaging]
    │
    ▼
  Mobile Device / Topic subscribers
```

## Tech Stack

| Component       | Version        |
|----------------|----------------|
| Java            | 21 (LTS)       |
| Spring Boot     | 3.3.5          |
| Spring Kafka    | 3.3.x          |
| Firebase Admin  | 9.3.0          |
| Resilience4j    | 2.2.0          |
| Kafka           | 3.7.x          |

> **Note:** Java 25 and Spring Boot 4 are not yet GA (as of 2025). This project uses Java 21 LTS + Spring Boot 3.3.x — the current enterprise standard.

---

## Quick Start

### 1. Firebase Setup

1. Go to [Firebase Console](https://console.firebase.google.com)
2. Select your project → **Project Settings** → **Service Accounts**
3. Click **Generate new private key** → download JSON
4. Replace `notification-consumer/src/main/resources/firebase-service-account.json`
5. Update `FIREBASE_PROJECT_ID` in `docker-compose.yml`

### 2. Run with Docker Compose

```bash
# Build and start all services
docker-compose up --build

# Kafka UI available at: http://localhost:8090
# Producer API:         http://localhost:8080/api
# Consumer Actuator:    http://localhost:8081/api/actuator/health
```

### 3. Run Locally (without Docker)

```bash
# Start Kafka only
docker-compose up zookeeper kafka kafka-ui -d

# Terminal 1 — Producer
cd notification-producer
./mvnw spring-boot:run

# Terminal 2 — Consumer
cd notification-consumer
./mvnw spring-boot:run
```

---

## API Reference

### Send Notification (Async — recommended)

```bash
curl -X POST http://localhost:8080/api/v1/notifications/send \
  -H "Content-Type: application/json" \
  -d '{
    "targetUserId": "user-123",
    "targetDeviceToken": "FCM_DEVICE_TOKEN_HERE",
    "title": "New Order",
    "body": "Your order #456 has been confirmed",
    "type": "PUSH_NOTIFICATION",
    "priority": 1,
    "data": {
      "orderId": "456",
      "screen": "ORDER_DETAIL"
    }
  }'
```

### Send Topic Broadcast

```bash
curl -X POST http://localhost:8080/api/v1/notifications/send \
  -H "Content-Type: application/json" \
  -d '{
    "targetUserId": "system",
    "targetTopic": "promotions",
    "title": "Flash Sale!",
    "body": "50% off for the next 2 hours",
    "type": "TOPIC_BROADCAST",
    "imageUrl": "https://example.com/sale.jpg"
  }'
```

### Send Sync (waits for Kafka ACK)

```bash
curl -X POST http://localhost:8080/api/v1/notifications/send-sync \
  -H "Content-Type: application/json" \
  -d '{ ... same payload ... }'
```

---

## Notification Types

| Type               | Required Field       | Description                          |
|--------------------|---------------------|--------------------------------------|
| PUSH_NOTIFICATION  | targetDeviceToken   | Send to single device via FCM token  |
| TOPIC_BROADCAST    | targetTopic         | Broadcast to FCM topic subscribers   |
| MULTICAST          | targetDeviceToken   | Send to multiple devices (extend to list) |

---

## Enterprise Patterns Used

### Producer
- **Idempotent Producer**: `enable.idempotence=true` prevents duplicates on retry
- **Exactly-once semantics**: `acks=all` + `min.insync.replicas=2`
- **Partitioning by userId**: same user's messages go to same partition (ordering)
- **Async + Sync endpoints**: flexibility for caller needs
- **MDC logging**: `correlationId` traced across all logs
- **Micrometer metrics**: success/failure counters → Prometheus

### Consumer
- **Manual ACK**: offset committed only after successful processing
- **Exponential backoff retry**: 1s → 2s → 4s before DLT
- **Dead Letter Topic**: permanently failed events preserved for ops
- **Resilience4j**: Retry + CircuitBreaker on Firebase calls
- **Concurrent consumers**: 3 threads per instance, scale horizontally
- **Graceful degradation**: Firebase circuit open → fallback (log/queue)

---

## Monitoring

| Metric                          | Description                        |
|--------------------------------|------------------------------------|
| `kafka.producer.messages.success` | Messages published to Kafka     |
| `kafka.producer.messages.failure` | Kafka publish failures          |
| `kafka.consumer.messages.received` | Messages consumed              |
| `kafka.consumer.messages.processed` | Successfully processed        |
| `kafka.consumer.processing.duration` | FCM round-trip time          |
| `fcm.messages.success`         | FCM sends succeeded                |
| `fcm.messages.failure`         | FCM sends failed                   |

Access Prometheus metrics: `http://localhost:8080/api/actuator/prometheus`

---

## Production Checklist

- [ ] Replace `firebase-service-account.json` with real credentials (use Kubernetes Secret / AWS Secrets Manager)
- [ ] Set `KAFKA_SECURITY_PROTOCOL=SASL_SSL` + configure SASL credentials
- [ ] Disable auto topic creation (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`), use Terraform/Helm
- [ ] Set `replicas: 3`, `min.insync.replicas: 2` in production Kafka
- [ ] Enable Kafka Schema Registry for Avro/Protobuf serialization
- [ ] Add distributed tracing (OpenTelemetry / Jaeger)
- [ ] Configure log aggregation (ELK / Loki)
- [ ] Set up alerting on DLT consumer lag and FCM failure rate
