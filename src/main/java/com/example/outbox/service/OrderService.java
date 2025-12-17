package com.example.outbox.service;

import com.example.outbox.controller.dto.CreateOrderRequest;
import com.example.outbox.domain.order.Order;
import com.example.outbox.domain.order.OrderStatus;
import com.example.outbox.event.EventType;
import com.example.outbox.event.KafkaTopics;
import com.example.outbox.event.OrderEvent;
import com.example.outbox.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * 주문 서비스
 *
 * Outbox 패턴의 핵심 사용 예시입니다.
 *
 * 핵심 포인트:
 * 1. @Transactional로 트랜잭션 시작
 * 2. 비즈니스 로직 수행 (주문 저장)
 * 3. 같은 트랜잭션 내에서 Outbox 이벤트 저장
 * 4. 트랜잭션 커밋 -> 둘 다 성공 또는 둘 다 롤백
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    /**
     * 주문 생성
     *
     * 이 메서드 안에서:
     * 1. Order 엔티티 저장
     * 2. Outbox 이벤트 저장 (같은 트랜잭션!)
     *
     * -> 트랜잭션이 커밋되면 둘 다 저장됨
     * -> 실패하면 둘 다 롤백됨
     */
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        log.info("주문 생성 시작: productName={}", request.getProductName());

        // 1. 주문 저장 (비즈니스 로직)
        Order order = Order.builder()
                .productName(request.getProductName())
                .quantity(request.getQuantity())
                .price(request.getPrice())
                .build();

        Order savedOrder = orderRepository.save(order);
        log.info("주문 저장 완료: orderId={}", savedOrder.getId());

        // 2. Outbox에 이벤트 저장 (같은 트랜잭션 내!)
        OrderEvent event = OrderEvent.from(
                savedOrder,
                java.util.UUID.randomUUID().toString(),
                EventType.ORDER_CREATED
        );

        outboxService.saveEvent(
                EventType.AGGREGATE_ORDER,
                savedOrder.getId().toString(),
                EventType.ORDER_CREATED,
                KafkaTopics.ORDER_EVENTS,
                event
        );

        log.info("주문 생성 및 이벤트 저장 완료: orderId={}", savedOrder.getId());
        return savedOrder;
    }

    /**
     * 주문 확정
     */
    @Transactional
    public Order confirmOrder(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("주문을 찾을 수 없습니다: " + orderId));

        order.updateStatus(OrderStatus.CONFIRMED);
        Order savedOrder = orderRepository.save(order);

        // Outbox에 이벤트 저장
        OrderEvent event = OrderEvent.from(
                savedOrder,
                java.util.UUID.randomUUID().toString(),
                EventType.ORDER_CONFIRMED
        );

        outboxService.saveEvent(
                EventType.AGGREGATE_ORDER,
                savedOrder.getId().toString(),
                EventType.ORDER_CONFIRMED,
                KafkaTopics.ORDER_EVENTS,
                event
        );

        log.info("주문 확정 완료: orderId={}", orderId);
        return savedOrder;
    }

    /**
     * 주문 취소
     */
    @Transactional
    public Order cancelOrder(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("주문을 찾을 수 없습니다: " + orderId));

        order.updateStatus(OrderStatus.CANCELLED);
        Order savedOrder = orderRepository.save(order);

        // Outbox에 이벤트 저장
        OrderEvent event = OrderEvent.from(
                savedOrder,
                java.util.UUID.randomUUID().toString(),
                EventType.ORDER_CANCELLED
        );

        outboxService.saveEvent(
                EventType.AGGREGATE_ORDER,
                savedOrder.getId().toString(),
                EventType.ORDER_CANCELLED,
                KafkaTopics.ORDER_EVENTS,
                event
        );

        log.info("주문 취소 완료: orderId={}", orderId);
        return savedOrder;
    }

    /**
     * 주문 조회
     */
    @Transactional(readOnly = true)
    public Order getOrder(Long orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("주문을 찾을 수 없습니다: " + orderId));
    }

    /**
     * 전체 주문 조회
     */
    @Transactional(readOnly = true)
    public List<Order> getAllOrders() {
        return orderRepository.findAll();
    }
}