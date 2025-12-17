package com.example.outbox;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Outbox 패턴 데모 애플리케이션
 *
 * Outbox 패턴이란?
 * - 마이크로서비스에서 데이터베이스 변경과 메시지 발행의 일관성을 보장하는 패턴
 * - 데이터베이스 트랜잭션 내에서 비즈니스 데이터와 함께 이벤트를 Outbox 테이블에 저장
 * - 별도의 프로세스(스케줄러)가 Outbox 테이블을 폴링하여 Kafka로 메시지 발행
 *
 * 장점:
 * 1. 데이터 일관성 보장 (트랜잭션 원자성)
 * 2. 메시지 발행 실패 시 재시도 가능
 * 3. 이벤트 순서 보장
 */
@SpringBootApplication
@EnableScheduling  // 스케줄러 활성화 (Outbox 폴링용)
public class OutboxApplication {
    public static void main(String[] args) {
        SpringApplication.run(OutboxApplication.class, args);
    }
}