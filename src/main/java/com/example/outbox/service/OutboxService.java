package com.example.outbox.service;

import com.example.outbox.domain.outbox.OutboxEvent;
import com.example.outbox.repository.OutboxEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Outbox 서비스 (핵심!)
 *
 * 이 서비스는 비즈니스 로직에서 이벤트를 Outbox 테이블에 저장하는 역할을 합니다.
 *
 * 중요한 점:
 * - 이 메서드는 비즈니스 트랜잭션 내에서 호출되어야 합니다.
 * - Propagation.MANDATORY를 사용하여 반드시 기존 트랜잭션 내에서 실행되도록 강제합니다.
 * - 이를 통해 비즈니스 데이터와 이벤트가 함께 커밋/롤백됩니다.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxService {

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    /**
     * Outbox에 이벤트 저장
     *
     * @param aggregateType 집계 타입 (예: ORDER)
     * @param aggregateId   집계 ID (예: 주문 ID)
     * @param eventType     이벤트 타입 (예: ORDER_CREATED)
     * @param topic         Kafka 토픽
     * @param payload       이벤트 페이로드 객체
     */
    @Transactional(propagation = Propagation.MANDATORY)  // 기존 트랜잭션 필수!
    public void saveEvent(String aggregateType, String aggregateId,
                          String eventType, String topic, Object payload) {
        try {
            // 페이로드를 JSON 문자열로 변환
            String payloadJson = objectMapper.writeValueAsString(payload);

            // Outbox 이벤트 생성 및 저장
            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .aggregateType(aggregateType)
                    .aggregateId(aggregateId)
                    .eventType(eventType)
                    .topic(topic)
                    .payload(payloadJson)
                    .build();

            outboxEventRepository.save(outboxEvent);

            log.info("Outbox 이벤트 저장 완료: eventId={}, eventType={}, aggregateId={}",
                    outboxEvent.getEventId(), eventType, aggregateId);

        } catch (JsonProcessingException e) {
            throw new RuntimeException("이벤트 페이로드 직렬화 실패", e);
        }
    }
}