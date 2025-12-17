## 서론

마이크로서비스에서 이벤트를 발행할 때 골치 아픈 문제가 있다.

**"DB 저장은 성공했는데, Kafka 발행이 실패하면?"**

주문은 저장됐는데 다른 서비스는 모른다. 데이터 정합성이 깨진다.

이 문제를 해결하는 패턴이 **Outbox 패턴**이다.
ㅤ
ㅤ
## 문제: 이중 쓰기 (Dual Write)

일반적인 코드를 보자.

```java
@Transactional
public void createOrder(OrderRequest request) {
    orderRepository.save(order);           // 1. DB 저장
    kafkaTemplate.send("order-events", event); // 2. Kafka 발행
}
```

문제는 DB와 Kafka가 **서로 다른 시스템**이라는 점이다.

![이미지: 이중 쓰기 문제 - DB 저장 성공, Kafka 발행 실패]

```
1. DB 저장 ✅ 성공
2. Kafka 발행 ❌ 실패

결과: 주문은 있는데, 다른 서비스는 모른다
```

`@Transactional`은 DB만 관리한다. Kafka는 트랜잭션 범위 밖이다.
ㅤ
ㅤ
## 해결: Outbox 패턴

핵심 아이디어는 단순하다.

> **Kafka에 직접 쏘지 말고, DB에 이벤트를 저장하자.**
> **별도 프로세스가 DB를 읽어서 Kafka로 발행하자.**

![이미지: Outbox 패턴 개념도]

```
[기존 방식]
DB 저장 → Kafka 발행   (두 시스템에 동시 쓰기 = 위험)

[Outbox 패턴]
DB 저장 + Outbox 저장 → 스케줄러 → Kafka 발행
      ↑
 같은 트랜잭션!
```

**왜 해결되는가?**
- 주문과 이벤트를 **같은 DB 트랜잭션**으로 저장
- 커밋되면 둘 다 저장, 롤백되면 둘 다 롤백
- **원자성 보장**
ㅤ
ㅤ
## 잠깐, 의문점들

### Q1. 같은 트랜잭션에서 Kafka도 발행하면 안 돼?

```java
@Transactional
public void createOrder(...) {
    orderRepository.save(order);        // 1. DB 저장
    outboxRepository.save(event);       // 2. Outbox 저장
    kafkaTemplate.send(...);            // 3. Kafka 발행 ← 여기서 실패하면?
}
```

**안 된다.** 이러면 처음 문제로 돌아간다.

```
시나리오 1: Kafka 실패
1. DB 저장 ✅
2. Outbox 저장 ✅
3. Kafka 발행 ❌
4. 예외 발생 → 트랜잭션 롤백 → 1, 2 다 롤백

결과: Kafka 때문에 주문 자체가 안 됨
```

```
시나리오 2: 커밋 실패
1. DB 저장 ✅
2. Outbox 저장 ✅
3. Kafka 발행 ✅
4. 트랜잭션 커밋 ❌ 실패

결과: Kafka엔 갔는데 DB엔 없음
```

**핵심:** Kafka는 DB 트랜잭션 범위 밖이다. 같이 묶을 수 없다.

```
┌─────────────────────────┐
│   DB 트랜잭션 범위      │
│   - orders 저장         │
│   - outbox 저장         │
└─────────────────────────┘
        ↑
    여기까지만 원자성 보장
        ↓
┌─────────────────────────┐
│   Kafka (별도 시스템)    │  ← 트랜잭션 밖!
└─────────────────────────┘
```
ㅤ
### Q2. 그럼 커밋 후에 비동기로 바로 발행하면 안 돼? 왜 스케줄러?

```java
@TransactionalEventListener(phase = AFTER_COMMIT)
public void afterCommit(OrderCreatedEvent event) {
    kafkaTemplate.send(...);  // 커밋 후 비동기 발행
}
```

이것도 가능하다. **근데 이 순간 앱이 죽으면?**

```
1. DB 커밋 ✅
2. 비동기 발행 시도 중... 💥 앱 크래시

→ Outbox에 PENDING으로 남아있음
→ 근데 발행해줄 놈이 없음
→ 이벤트 유실
```

**스케줄러가 있으면:**

```
1. DB 커밋 ✅
2. 비동기 발행 시도 중... 💥 앱 크래시
3. (앱 재시작)
4. 스케줄러가 PENDING 조회 → 재발행 ✅
```

| 방식 | 속도 | 앱 크래시 시 |
|------|------|-------------|
| 비동기만 | 빠름 | 유실 가능 |
| 스케줄러만 | 5초 지연 | 복구 가능 |
| 비동기 + 스케줄러 | 빠름 | 복구 가능 |

**실무에서는 비동기 + 스케줄러 조합**을 쓴다. 평소엔 바로 보내고, 실패하거나 누락된 건 스케줄러가 잡아준다.

이 글에서는 이해하기 쉽게 스케줄러만 사용한다.
ㅤ
ㅤ
## 전체 흐름

![이미지: 전체 아키텍처]

```
[1] API 호출
      ↓
[2] 주문 저장 + Outbox 저장 (같은 트랜잭션)
      ↓
[3] 트랜잭션 커밋
      ↓
[4] 스케줄러가 5초마다 Outbox 조회
      ↓
[5] Kafka로 발행
      ↓
[6] Consumer가 수신
```
ㅤ
ㅤ
## 핵심 코드

### 1. Outbox 테이블

```sql
CREATE TABLE outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    event_id        VARCHAR(255) UNIQUE NOT NULL,  -- 중복 방지용
    event_type      VARCHAR(255) NOT NULL,         -- ORDER_CREATED 등
    aggregate_id    VARCHAR(255) NOT NULL,         -- 주문번호
    topic           VARCHAR(255) NOT NULL,         -- Kafka 토픽
    payload         TEXT NOT NULL,                 -- JSON 데이터
    status          VARCHAR(50) NOT NULL,          -- PENDING, SENT, FAILED
    created_at      TIMESTAMP NOT NULL
);
```
ㅤ
### 2. 주문 서비스 - 핵심!

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    @Transactional  // 트랜잭션 시작
    public Order createOrder(CreateOrderRequest request) {

        // 1. 주문 저장
        Order order = Order.builder()
                .productName(request.getProductName())
                .quantity(request.getQuantity())
                .price(request.getPrice())
                .build();
        Order savedOrder = orderRepository.save(order);

        // 2. Outbox에 이벤트 저장 (같은 트랜잭션!)
        outboxService.saveEvent(
                "ORDER",
                savedOrder.getId().toString(),
                "ORDER_CREATED",
                "order-events",
                OrderEvent.from(savedOrder)
        );

        return savedOrder;
    }
    // 트랜잭션 커밋 → 둘 다 저장됨
}
```

**포인트:** Kafka 코드가 없다. DB 저장만 한다.
ㅤ
### 3. Outbox 서비스

```java
@Service
@RequiredArgsConstructor
public class OutboxService {

    private final OutboxEventRepository repository;
    private final ObjectMapper objectMapper;

    @Transactional(propagation = Propagation.MANDATORY)  // 기존 트랜잭션 필수!
    public void saveEvent(String aggregateType, String aggregateId,
                          String eventType, String topic, Object payload) {

        OutboxEvent event = OutboxEvent.builder()
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .eventType(eventType)
                .topic(topic)
                .payload(objectMapper.writeValueAsString(payload))
                .build();

        repository.save(event);
    }
}
```

**`Propagation.MANDATORY`**: 기존 트랜잭션이 없으면 에러. 실수 방지용.
ㅤ
### 4. 스케줄러 - Kafka 발행

```java
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 5000)  // 5초마다 실행
    @Transactional
    public void processOutboxEvents() {

        // 1. PENDING 상태 조회
        List<OutboxEvent> events = repository
                .findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING);

        for (OutboxEvent event : events) {
            try {
                // 2. Kafka 발행
                kafkaTemplate.send(
                        event.getTopic(),
                        event.getAggregateId(),
                        event.getPayload()
                ).get();

                // 3. 성공 → SENT
                event.markAsSent();

            } catch (Exception e) {
                // 4. 실패 → FAILED
                event.markAsFailed();
            }
            repository.save(event);
        }
    }
}
```
ㅤ
### 5. Consumer

```java
@Service
public class OrderEventConsumer {

    private final Set<String> processedIds = ConcurrentHashMap.newKeySet();

    @KafkaListener(topics = "order-events", groupId = "order-consumer")
    public void consume(ConsumerRecord<String, String> record) {

        OrderEvent event = objectMapper.readValue(record.value(), OrderEvent.class);

        // 멱등성 체크 (중복 처리 방지)
        if (processedIds.contains(event.getEventId())) {
            return;  // 이미 처리함
        }

        // 이벤트 처리
        handleOrderCreated(event);

        processedIds.add(event.getEventId());
    }
}
```
ㅤ
ㅤ
## 실행 테스트

### 인프라 실행

```bash
docker-compose up -d
./gradlew bootRun
```

### 주문 생성

```bash
curl -X POST http://localhost:8080/api/orders \
     -H "Content-Type: application/json" \
     -d '{"productName":"맥북","quantity":1,"price":3500000}'
```

### 결과 확인

**1. DB 확인**

![이미지: DB 테이블 조회 - orders, outbox_events]

```
outbox_events 테이블:
status = PENDING → (5초 후) → SENT
```

**2. Kafka UI 확인** (http://localhost:8090)

![이미지: Kafka UI - 메시지 확인]

**3. 로그 확인**

```
주문 저장 완료: orderId=1
Outbox 이벤트 저장 완료
... (5초 후) ...
Kafka 발행 성공: topic=order-events
... (Consumer) ...
주문 생성 이벤트 처리: orderId=1
```

![이미지: 애플리케이션 로그]
ㅤ
ㅤ
## Kafka 장애 시

```
[1] 주문 생성 → DB 저장 ✅
[2] 스케줄러 실행 → Kafka 발행 ❌ (Kafka 죽음)
[3] status = FAILED, retryCount++
[4] (1분 후) 재시도 스케줄러 → PENDING으로 복구
[5] Kafka 복구 후 재발행 ✅
```

**핵심: 이벤트가 DB에 있으니 유실되지 않는다.**
ㅤ
ㅤ
## 정리

| 구분 | 직접 발행 | Outbox 패턴 |
|------|-----------|-------------|
| 원자성 | X | O |
| Kafka 장애 시 | 이벤트 유실 | DB에 보관 |
| 지연 | 즉시 | 폴링 주기 (5초) |

**Outbox 패턴 핵심:**
1. 비즈니스 데이터 + 이벤트를 **같은 트랜잭션**으로 저장
2. 스케줄러가 **DB를 폴링**해서 Kafka 발행
3. **원자성 보장** = 데이터 정합성 보장