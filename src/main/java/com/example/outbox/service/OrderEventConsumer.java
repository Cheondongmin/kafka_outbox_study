package com.example.outbox.service;

import com.example.outbox.event.EventType;
import com.example.outbox.event.KafkaTopics;
import com.example.outbox.event.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 주문 이벤트 Consumer
 *
 * Kafka에서 주문 관련 이벤트를 수신하여 처리합니다.
 *
 * 실제 마이크로서비스에서는 이 Consumer가 다른 서비스에 위치하며,
 * 주문 이벤트를 받아 해당 서비스의 비즈니스 로직을 수행합니다.
 * (예: 재고 차감, 결제 처리, 배송 준비 등)
 *
 * 중요: 멱등성(Idempotency) 처리
 * - 같은 메시지가 중복으로 도착할 수 있으므로 멱등성 처리 필수
 * - eventId를 사용하여 이미 처리한 이벤트인지 확인
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final ObjectMapper objectMapper;

    // 처리된 이벤트 ID 저장 (실제로는 DB나 Redis 사용 권장)
    private final Set<String> processedEventIds = ConcurrentHashMap.newKeySet();

    /**
     * 주문 이벤트 수신
     *
     * @KafkaListener 어노테이션으로 해당 토픽을 구독합니다.
     */
    @KafkaListener(
            topics = KafkaTopics.ORDER_EVENTS,
            groupId = "order-event-consumer-group"
    )
    public void consume(ConsumerRecord<String, String> record) {
        log.info("=== Kafka 메시지 수신 ===");
        log.info("Topic: {}", record.topic());
        log.info("Partition: {}", record.partition());
        log.info("Offset: {}", record.offset());
        log.info("Key: {}", record.key());
        log.info("Value: {}", record.value());

        try {
            // 1. JSON을 OrderEvent 객체로 역직렬화
            OrderEvent event = objectMapper.readValue(record.value(), OrderEvent.class);

            // 2. 멱등성 체크: 이미 처리한 이벤트인지 확인
            if (processedEventIds.contains(event.getEventId())) {
                log.warn("이미 처리된 이벤트입니다. 스킵합니다: eventId={}", event.getEventId());
                return;
            }

            // 3. 이벤트 타입에 따른 처리
            switch (event.getEventType()) {
                case EventType.ORDER_CREATED:
                    handleOrderCreated(event);
                    break;
                case EventType.ORDER_CONFIRMED:
                    handleOrderConfirmed(event);
                    break;
                case EventType.ORDER_CANCELLED:
                    handleOrderCancelled(event);
                    break;
                default:
                    log.warn("알 수 없는 이벤트 타입: {}", event.getEventType());
            }

            // 4. 처리 완료된 이벤트 ID 저장
            processedEventIds.add(event.getEventId());

            log.info("이벤트 처리 완료: eventId={}, eventType={}",
                    event.getEventId(), event.getEventType());

        } catch (Exception e) {
            log.error("이벤트 처리 실패: {}", e.getMessage(), e);
            // 실제로는 DLQ(Dead Letter Queue)로 보내거나 재시도 로직 구현
            throw new RuntimeException("이벤트 처리 실패", e);
        }
    }

    /**
     * 주문 생성 이벤트 처리
     */
    private void handleOrderCreated(OrderEvent event) {
        log.info(">>> 주문 생성 이벤트 처리");
        log.info("주문 ID: {}", event.getOrderId());
        log.info("상품명: {}", event.getProductName());
        log.info("수량: {}", event.getQuantity());
        log.info("가격: {}", event.getPrice());

        // 실제 비즈니스 로직 예시:
        // - 재고 서비스: 재고 예약
        // - 결제 서비스: 결제 대기 상태 생성
        // - 알림 서비스: 주문 접수 알림 발송
    }

    /**
     * 주문 확정 이벤트 처리
     */
    private void handleOrderConfirmed(OrderEvent event) {
        log.info(">>> 주문 확정 이벤트 처리");
        log.info("주문 ID: {}", event.getOrderId());

        // 실제 비즈니스 로직 예시:
        // - 재고 서비스: 재고 차감 확정
        // - 결제 서비스: 결제 처리
        // - 배송 서비스: 배송 준비 시작
    }

    /**
     * 주문 취소 이벤트 처리
     */
    private void handleOrderCancelled(OrderEvent event) {
        log.info(">>> 주문 취소 이벤트 처리");
        log.info("주문 ID: {}", event.getOrderId());

        // 실제 비즈니스 로직 예시:
        // - 재고 서비스: 재고 복구
        // - 결제 서비스: 환불 처리
        // - 알림 서비스: 주문 취소 알림 발송
    }
}