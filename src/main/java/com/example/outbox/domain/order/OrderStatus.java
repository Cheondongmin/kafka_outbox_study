package com.example.outbox.domain.order;

/**
 * 주문 상태 열거형
 */
public enum OrderStatus {
    CREATED,    // 주문 생성됨
    CONFIRMED,  // 주문 확정됨
    SHIPPED,    // 배송 시작됨
    DELIVERED,  // 배송 완료됨
    CANCELLED   // 주문 취소됨
}