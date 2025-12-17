package com.example.outbox.event;

/**
 * 이벤트 타입 상수
 */
public final class EventType {

    private EventType() {}

    // 주문 관련 이벤트
    public static final String ORDER_CREATED = "ORDER_CREATED";
    public static final String ORDER_CONFIRMED = "ORDER_CONFIRMED";
    public static final String ORDER_CANCELLED = "ORDER_CANCELLED";
    public static final String ORDER_SHIPPED = "ORDER_SHIPPED";
    public static final String ORDER_DELIVERED = "ORDER_DELIVERED";

    // 집계 타입
    public static final String AGGREGATE_ORDER = "ORDER";
}