package com.tushar.payment_service.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import dto.KafkaTopic;
import dto.PaymentEvent;

@Component
public class PaymentDLQConsumer {

    private final ObjectMapper objectMapper;

    public PaymentDLQConsumer() {
        this.objectMapper = new ObjectMapper();
    }

    @KafkaListener(topics = KafkaTopic.PAYMENT_DLT, groupId = "payment-dlq-group")
    public void consume(String payload) {
        try {
            PaymentEvent event = objectMapper.readValue(payload, PaymentEvent.class);
            System.err.println("[payment-service] DLQ event received: " + event);
        } catch (Exception ex) {
            System.err.println("[payment-service] Failed to parse DLQ payload: " + ex.getMessage());
        }
    }
}
