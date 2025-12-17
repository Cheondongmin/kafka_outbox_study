package com.example.outbox.scheduler;

import com.example.outbox.domain.outbox.OutboxEvent;
import com.example.outbox.domain.outbox.OutboxStatus;
import com.example.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Outbox Relay 스케줄러 (핵심!)
 *
 * 이 스케줄러가 Outbox 패턴의 두 번째 핵심 구성요소입니다.
 *
 * 동작 흐름:
 * 1. 주기적으로 Outbox 테이블에서 PENDING 상태의 이벤트 조회
 * 2. Kafka로 메시지 발행
 * 3. 발행 성공 시 상태를 SENT로 변경
 * 4. 발행 실패 시 상태를 FAILED로 변경 (재시도 로직 포함)
 *
 * 폴링 방식의 장점:
 * - 구현이 단순함
 * - Kafka 장애 시에도 DB에 이벤트가 남아있어 복구 가능
 *
 * 폴링 방식의 단점:
 * - 폴링 주기만큼의 지연 발생
 * - DB 부하 발생 (CDC 방식으로 개선 가능)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Outbox 이벤트 발행 스케줄러
     *
     * 5초마다 실행되어 PENDING 상태의 이벤트를 Kafka로 발행합니다.
     */
    @Scheduled(fixedDelay = 5000)  // 5초마다 실행
    @Transactional
    public void processOutboxEvents() {
        // 1. PENDING 상태의 이벤트 조회 (최대 100개)
        List<OutboxEvent> pendingEvents = outboxEventRepository
                .findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING);

        if (pendingEvents.isEmpty()) {
            return;  // 처리할 이벤트 없음
        }

        log.info("Outbox 이벤트 처리 시작: {}개", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            try {
                // 2. Kafka로 메시지 발행
                CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(
                        event.getTopic(),           // 토픽
                        event.getAggregateId(),     // 키 (파티셔닝용)
                        event.getPayload()          // 메시지 본문 (JSON)
                );

                // 3. 발행 결과 처리
                future.whenComplete((result, ex) -> {
                    if (ex == null) {
                        // 성공
                        log.info("Kafka 발행 성공: eventId={}, topic={}, partition={}, offset={}",
                                event.getEventId(),
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    } else {
                        // 실패
                        log.error("Kafka 발행 실패: eventId={}, error={}",
                                event.getEventId(), ex.getMessage());
                    }
                });

                // 동기적으로 결과 대기 (트랜잭션 내에서 상태 변경을 위해)
                future.get();

                // 4. 발행 성공 시 상태 변경
                event.markAsSent();
                outboxEventRepository.save(event);

            } catch (Exception e) {
                // 5. 발행 실패 시 상태 변경
                log.error("Outbox 이벤트 발행 실패: eventId={}, error={}",
                        event.getEventId(), e.getMessage());
                event.markAsFailed();
                outboxEventRepository.save(event);
            }
        }

        log.info("Outbox 이벤트 처리 완료");
    }

    /**
     * 실패한 이벤트 재시도 스케줄러
     *
     * 1분마다 실행되어 FAILED 상태이면서 재시도 횟수가 3회 미만인 이벤트를
     * PENDING으로 변경하여 재시도합니다.
     */
    @Scheduled(fixedDelay = 60000)  // 1분마다 실행
    @Transactional
    public void retryFailedEvents() {
        List<OutboxEvent> failedEvents = outboxEventRepository
                .findByStatusAndRetryCountLessThan(OutboxStatus.FAILED, 3);

        if (failedEvents.isEmpty()) {
            return;
        }

        log.info("실패한 이벤트 재시도: {}개", failedEvents.size());

        for (OutboxEvent event : failedEvents) {
            event.markForRetry();
            outboxEventRepository.save(event);
            log.info("재시도 대기열에 추가: eventId={}, retryCount={}",
                    event.getEventId(), event.getRetryCount());
        }
    }

    /**
     * 오래된 SENT 이벤트 정리 스케줄러
     *
     * 매일 새벽 3시에 실행되어 7일 이상 된 SENT 이벤트를 삭제합니다.
     */
    @Scheduled(cron = "0 0 3 * * *")  // 매일 새벽 3시
    @Transactional
    public void cleanupOldEvents() {
        LocalDateTime sevenDaysAgo = LocalDateTime.now().minusDays(7);
        int deletedCount = outboxEventRepository
                .deleteOldSentEvents(OutboxStatus.SENT, sevenDaysAgo);

        if (deletedCount > 0) {
            log.info("오래된 Outbox 이벤트 정리 완료: {}개 삭제", deletedCount);
        }
    }
}