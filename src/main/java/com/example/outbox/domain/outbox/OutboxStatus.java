package com.example.outbox.domain.outbox;

/**
 * Outbox 이벤트 상태
 *
 * PENDING -> SENT (성공)
 * PENDING -> FAILED (실패) -> PENDING (재시도)
 */
public enum OutboxStatus {
    PENDING,  // 발행 대기 중
    SENT,     // 발행 완료
    FAILED    // 발행 실패
}