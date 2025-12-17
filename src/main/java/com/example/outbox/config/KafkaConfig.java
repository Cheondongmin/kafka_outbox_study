package com.example.outbox.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka 설정
 *
 * 토픽 자동 생성 설정
 */
@Configuration
public class KafkaConfig {

    /**
     * order-events 토픽 생성
     *
     * partitions: 파티션 수 (병렬 처리 단위)
     * replicas: 복제본 수 (고가용성, 단일 브로커면 1)
     */
    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events")
                .partitions(3)   // 파티션 3개
                .replicas(1)     // 복제본 1개 (개발 환경)
                .build();
    }
}