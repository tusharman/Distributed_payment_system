package com.tushar.payment_service.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tushar.payment_service.service.OrchestratorService;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import dto.PaymentEvent;

@Component
public class PaymentEventConsumer {

    private final OrchestratorService orchestrator;
    private final ObjectMapper objectMapper;

    public PaymentEventConsumer(OrchestratorService orchestrator) {
        this.orchestrator = orchestrator;
        this.objectMapper = new ObjectMapper();
    }

    @KafkaListener(topics = "payment-events", groupId = "orchestrator-group")
    public void consume(String message) {
        try {
            PaymentEvent event = objectMapper.readValue(message, PaymentEvent.class);
            orchestrator.handleEvent(event);
        } catch (Exception ex) {
            System.err.println("Failed to parse payment event: " + ex.getMessage());
            throw new RuntimeException(ex);
        }
    }
}