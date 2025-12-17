package com.example.outbox.repository;

import com.example.outbox.domain.outbox.OutboxEvent;
import com.example.outbox.domain.outbox.OutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Outbox 이벤트 레포지토리
 *
 * 스케줄러가 이 레포지토리를 통해 발행 대기 중인 이벤트를 조회합니다.
 */
@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * PENDING 상태의 이벤트 조회 (생성 시간순)
     * - 스케줄러가 주기적으로 호출
     * - LIMIT을 걸어 한 번에 처리할 양을 제한
     */
    List<OutboxEvent> findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus status);

    /**
     * 오래된 SENT 이벤트 삭제 (정리용)
     * - 디스크 공간 확보를 위해 주기적으로 실행
     */
    @Modifying
    @Query("DELETE FROM OutboxEvent o WHERE o.status = :status AND o.sentAt < :beforeDate")
    int deleteOldSentEvents(@Param("status") OutboxStatus status,
                            @Param("beforeDate") LocalDateTime beforeDate);

    /**
     * FAILED 상태 + 재시도 횟수가 특정 값 미만인 이벤트 조회
     * - 재시도 로직에서 사용
     */
    List<OutboxEvent> findByStatusAndRetryCountLessThan(OutboxStatus status, Integer maxRetryCount);
}