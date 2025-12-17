package com.example.outbox.domain.outbox;

import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Outbox 이벤트 엔티티 (핵심!)
 *
 * 이 테이블이 Outbox 패턴의 핵심입니다.
 * 비즈니스 트랜잭션과 함께 이벤트 정보를 저장합니다.
 *
 * 동작 흐름:
 * 1. 비즈니스 로직 실행 시 이 테이블에 이벤트 저장 (같은 트랜잭션)
 * 2. 스케줄러가 주기적으로 PENDING 상태의 이벤트를 조회
 * 3. Kafka로 메시지 발행
 * 4. 발행 성공 시 상태를 SENT로 변경
 */
@Entity
@Table(name = "outbox_events", indexes = {
    @Index(name = "idx_outbox_status", columnList = "status"),
    @Index(name = "idx_outbox_created_at", columnList = "createdAt")
})
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /**
     * 고유 이벤트 ID (멱등성 보장용)
     * - Consumer에서 중복 처리 방지에 사용
     */
    @Column(nullable = false, unique = true)
    private String eventId;

    /**
     * 집계 타입 (예: ORDER, PAYMENT, USER 등)
     * - 어떤 도메인의 이벤트인지 구분
     */
    @Column(nullable = false)
    private String aggregateType;

    /**
     * 집계 ID (예: 주문번호, 결제번호 등)
     * - 해당 도메인의 식별자
     */
    @Column(nullable = false)
    private String aggregateId;

    /**
     * 이벤트 타입 (예: ORDER_CREATED, ORDER_CANCELLED 등)
     * - 어떤 이벤트가 발생했는지
     */
    @Column(nullable = false)
    private String eventType;

    /**
     * Kafka 토픽 이름
     * - 이 이벤트를 발행할 토픽
     */
    @Column(nullable = false)
    private String topic;

    /**
     * 이벤트 페이로드 (JSON)
     * - 실제 이벤트 데이터
     */
    @Column(columnDefinition = "TEXT", nullable = false)
    private String payload;

    /**
     * 이벤트 상태
     */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OutboxStatus status;

    @Column(nullable = false)
    private LocalDateTime createdAt;

    private LocalDateTime sentAt;

    /**
     * 재시도 횟수
     */
    @Column(nullable = false)
    private Integer retryCount;

    @Builder
    public OutboxEvent(String aggregateType, String aggregateId, String eventType,
                       String topic, String payload) {
        this.eventId = UUID.randomUUID().toString();
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.topic = topic;
        this.payload = payload;
        this.status = OutboxStatus.PENDING;
        this.createdAt = LocalDateTime.now();
        this.retryCount = 0;
    }

    /**
     * 발행 성공 처리
     */
    public void markAsSent() {
        this.status = OutboxStatus.SENT;
        this.sentAt = LocalDateTime.now();
    }

    /**
     * 발행 실패 처리
     */
    public void markAsFailed() {
        this.status = OutboxStatus.FAILED;
        this.retryCount++;
    }

    /**
     * 재시도를 위해 PENDING으로 복구
     */
    public void markForRetry() {
        this.status = OutboxStatus.PENDING;
    }
}