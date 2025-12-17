package com.example.outbox.event;

import com.example.outbox.domain.order.Order;
import com.example.outbox.domain.order.OrderStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 주문 이벤트 DTO
 *
 * Kafka로 발행되는 실제 메시지 형태입니다.
 * Outbox 테이블의 payload 필드에 JSON으로 저장됩니다.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String eventId;
    private String eventType;
    private Long orderId;
    private String productName;
    private Integer quantity;
    private BigDecimal price;
    private OrderStatus status;
    private LocalDateTime occurredAt;

    /**
     * Order 엔티티로부터 이벤트 생성
     */
    public static OrderEvent from(Order order, String eventId, String eventType) {
        return OrderEvent.builder()
                .eventId(eventId)
                .eventType(eventType)
                .orderId(order.getId())
                .productName(order.getProductName())
                .quantity(order.getQuantity())
                .price(order.getPrice())
                .status(order.getStatus())
                .occurredAt(LocalDateTime.now())
                .build();
    }
}