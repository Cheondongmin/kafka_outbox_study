package com.example.outbox.controller;

import com.example.outbox.controller.dto.CreateOrderRequest;
import com.example.outbox.controller.dto.OrderResponse;
import com.example.outbox.domain.order.Order;
import com.example.outbox.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * 주문 REST API 컨트롤러
 *
 * 테스트 방법:
 *
 * 1. 주문 생성:
 *    curl -X POST http://localhost:8080/api/orders \
 *         -H "Content-Type: application/json" \
 *         -d '{"productName":"노트북","quantity":1,"price":1500000}'
 *
 * 2. 주문 조회:
 *    curl http://localhost:8080/api/orders/1
 *
 * 3. 주문 확정:
 *    curl -X POST http://localhost:8080/api/orders/1/confirm
 *
 * 4. 주문 취소:
 *    curl -X POST http://localhost:8080/api/orders/1/cancel
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    /**
     * 주문 생성
     */
    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @Valid @RequestBody CreateOrderRequest request) {
        log.info("주문 생성 API 호출: {}", request);
        Order order = orderService.createOrder(request);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(OrderResponse.from(order));
    }

    /**
     * 주문 조회
     */
    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable Long orderId) {
        log.info("주문 조회 API 호출: orderId={}", orderId);
        Order order = orderService.getOrder(orderId);
        return ResponseEntity.ok(OrderResponse.from(order));
    }

    /**
     * 전체 주문 조회
     */
    @GetMapping
    public ResponseEntity<List<OrderResponse>> getAllOrders() {
        log.info("전체 주문 조회 API 호출");
        List<Order> orders = orderService.getAllOrders();
        List<OrderResponse> responses = orders.stream()
                .map(OrderResponse::from)
                .toList();
        return ResponseEntity.ok(responses);
    }

    /**
     * 주문 확정
     */
    @PostMapping("/{orderId}/confirm")
    public ResponseEntity<OrderResponse> confirmOrder(@PathVariable Long orderId) {
        log.info("주문 확정 API 호출: orderId={}", orderId);
        Order order = orderService.confirmOrder(orderId);
        return ResponseEntity.ok(OrderResponse.from(order));
    }

    /**
     * 주문 취소
     */
    @PostMapping("/{orderId}/cancel")
    public ResponseEntity<OrderResponse> cancelOrder(@PathVariable Long orderId) {
        log.info("주문 취소 API 호출: orderId={}", orderId);
        Order order = orderService.cancelOrder(orderId);
        return ResponseEntity.ok(OrderResponse.from(order));
    }
}