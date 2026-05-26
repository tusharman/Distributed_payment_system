package com.tushar.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.tushar.model.NotificationLog;

import dto.PaymentEventType;

@Repository
public interface NotificationLogRepository
        extends JpaRepository<NotificationLog, String> {

    boolean existsByPaymentIdAndEventType(
            String paymentId,
            PaymentEventType eventType
    );
}
