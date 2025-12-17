# Kafka Outbox 패턴 데모 프로젝트

Kafka와 Outbox 패턴을 학습하기 위한 Spring Boot 프로젝트입니다.

## Outbox 패턴이란?

마이크로서비스 아키텍처에서 **데이터베이스 트랜잭션**과 **메시지 발행**의 일관성을 보장하는 패턴입니다.

### 문제 상황

```
1. 주문 저장 (DB) ← 성공
2. Kafka 메시지 발행 ← 실패!
→ 데이터 불일치 발생!
```

### 해결 방법 (Outbox 패턴)

```
1. 주문 저장 (DB) + Outbox 테이블에 이벤트 저장 ← 같은 트랜잭션
2. 스케줄러가 Outbox 테이블을 폴링하여 Kafka로 발행
3. 발행 성공 시 상태 변경
```

## 아키텍처

```
┌─────────────────────────────────────────────────────────────┐
│                     Spring Boot Application                  │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   ┌──────────────┐    ┌──────────────┐    ┌──────────────┐  │
│   │   REST API   │───▶│ OrderService │───▶│  Repository  │  │
│   │  Controller  │    │              │    │              │  │
│   └──────────────┘    └──────┬───────┘    └──────┬───────┘  │
│                              │                    │          │
│                              ▼                    ▼          │
│                       ┌──────────────┐    ┌──────────────┐  │
│                       │OutboxService │    │  PostgreSQL  │  │
│                       │              │───▶│  - orders    │  │
│                       └──────────────┘    │  - outbox    │  │
│                                           └──────────────┘  │
│                                                  ▲          │
│   ┌──────────────────────────────────────────────┤          │
│   │                                              │          │
│   │   ┌──────────────┐    ┌──────────────┐       │          │
│   │   │   Outbox     │───▶│    Kafka     │       │          │
│   │   │   Relay      │    │   Producer   │       │          │
│   │   │  (Scheduler) │    │              │       │          │
│   │   └──────────────┘    └──────┬───────┘       │          │
│   │                              │               │          │
│   └──────────────────────────────┼───────────────┘          │
│                                  │                          │
│                                  ▼                          │
│                           ┌──────────────┐                  │
│                           │    Kafka     │                  │
│                           │   Broker     │                  │
│                           └──────┬───────┘                  │
│                                  │                          │
│                                  ▼                          │
│                           ┌──────────────┐                  │
│                           │   Consumer   │                  │
│                           │              │                  │
│                           └──────────────┘                  │
└─────────────────────────────────────────────────────────────┘
```

## 프로젝트 구조

```
src/main/java/com/example/outbox/
├── OutboxApplication.java          # 메인 애플리케이션
├── config/
│   ├── JacksonConfig.java          # JSON 직렬화 설정
│   └── KafkaConfig.java            # Kafka 토픽 설정
├── controller/
│   ├── OrderController.java        # REST API 컨트롤러
│   └── dto/
│       ├── CreateOrderRequest.java # 주문 생성 요청 DTO
│       └── OrderResponse.java      # 주문 응답 DTO
├── domain/
│   ├── order/
│   │   ├── Order.java              # 주문 엔티티
│   │   └── OrderStatus.java        # 주문 상태 enum
│   └── outbox/
│       ├── OutboxEvent.java        # Outbox 이벤트 엔티티 (핵심!)
│       └── OutboxStatus.java       # Outbox 상태 enum
├── event/
│   ├── EventType.java              # 이벤트 타입 상수
│   ├── KafkaTopics.java            # Kafka 토픽 상수
│   └── OrderEvent.java             # 주문 이벤트 DTO
├── repository/
│   ├── OrderRepository.java        # 주문 레포지토리
│   └── OutboxEventRepository.java  # Outbox 레포지토리
├── scheduler/
│   └── OutboxRelayScheduler.java   # Outbox 릴레이 스케줄러 (핵심!)
└── service/
    ├── OrderService.java           # 주문 서비스
    ├── OutboxService.java          # Outbox 서비스 (핵심!)
    └── OrderEventConsumer.java     # Kafka Consumer
```

## 핵심 코드 설명

### 1. OutboxEvent 엔티티 (outbox_events 테이블)

```java
@Entity
@Table(name = "outbox_events")
public class OutboxEvent {
    private String eventId;      // 고유 이벤트 ID (멱등성 보장)
    private String aggregateType; // 집계 타입 (ORDER)
    private String aggregateId;   // 집계 ID (주문번호)
    private String eventType;     // 이벤트 타입 (ORDER_CREATED)
    private String topic;         // Kafka 토픽
    private String payload;       // 이벤트 데이터 (JSON)
    private OutboxStatus status;  // PENDING, SENT, FAILED
    // ...
}
```

### 2. OutboxService (이벤트 저장)

```java
@Transactional(propagation = Propagation.MANDATORY)  // 기존 트랜잭션 필수!
public void saveEvent(...) {
    // Outbox 테이블에 이벤트 저장
    // 비즈니스 트랜잭션과 같이 커밋/롤백됨
}
```

### 3. OrderService (비즈니스 로직)

```java
@Transactional
public Order createOrder(CreateOrderRequest request) {
    // 1. 주문 저장
    Order savedOrder = orderRepository.save(order);

    // 2. Outbox에 이벤트 저장 (같은 트랜잭션!)
    outboxService.saveEvent(...);

    return savedOrder;
}
// → 트랜잭션 커밋 시 둘 다 저장됨
```

### 4. OutboxRelayScheduler (Kafka 발행)

```java
@Scheduled(fixedDelay = 5000)  // 5초마다 실행
@Transactional
public void processOutboxEvents() {
    // 1. PENDING 상태 이벤트 조회
    // 2. Kafka로 발행
    // 3. 성공 시 SENT로 변경
}
```

## 실행 방법

### 1. 인프라 실행 (Docker Compose)

```bash
docker-compose up -d
```

### 2. 애플리케이션 실행

```bash
./gradlew bootRun
```

### 3. API 테스트

#### 주문 생성
```bash
curl -X POST http://localhost:8080/api/orders \
     -H "Content-Type: application/json" \
     -d '{"productName":"노트북","quantity":1,"price":1500000}'
```

#### 주문 조회
```bash
curl http://localhost:8080/api/orders/1
```

#### 전체 주문 조회
```bash
curl http://localhost:8080/api/orders
```

#### 주문 확정
```bash
curl -X POST http://localhost:8080/api/orders/1/confirm
```

#### 주문 취소
```bash
curl -X POST http://localhost:8080/api/orders/1/cancel
```

## 모니터링

### Kafka UI
http://localhost:8090 에서 Kafka 토픽과 메시지를 확인할 수 있습니다.

### 로그 확인
애플리케이션 로그에서 다음을 확인할 수 있습니다:
- 주문 저장 로그
- Outbox 이벤트 저장 로그
- Kafka 발행 성공/실패 로그
- Consumer 메시지 수신 로그

## 동작 흐름

```
1. POST /api/orders 호출
   ↓
2. OrderService.createOrder() 실행 (트랜잭션 시작)
   ↓
3. Order 엔티티 저장 (orders 테이블)
   ↓
4. OutboxService.saveEvent() 호출
   ↓
5. OutboxEvent 저장 (outbox_events 테이블, status=PENDING)
   ↓
6. 트랜잭션 커밋 (Order + OutboxEvent 함께 저장됨)
   ↓
7. (5초 후) OutboxRelayScheduler 실행
   ↓
8. PENDING 상태 이벤트 조회
   ↓
9. Kafka로 메시지 발행
   ↓
10. 발행 성공 시 status를 SENT로 변경
    ↓
11. OrderEventConsumer가 메시지 수신 및 처리
```

## 기술 스택

- Java 17
- Spring Boot 3.2.0
- Spring Data JPA
- Spring Kafka
- PostgreSQL
- Docker / Docker Compose

## 참고 자료

- [Microservices Patterns - Chris Richardson](https://microservices.io/patterns/data/transactional-outbox.html)
- [Kafka 공식 문서](https://kafka.apache.org/documentation/)