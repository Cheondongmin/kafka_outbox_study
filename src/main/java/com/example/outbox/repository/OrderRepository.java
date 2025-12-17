package com.example.outbox.repository;

import com.example.outbox.domain.order.Order;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

/**
 * 주문 레포지토리
 */
@Repository
public interface OrderRepository extends JpaRepository<Order, Long> {
}