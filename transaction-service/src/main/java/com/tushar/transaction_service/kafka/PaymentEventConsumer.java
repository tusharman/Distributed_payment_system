package com.tushar.transaction_service.kafka;

import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.tushar.transaction_service.service.TransactionService;

import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentEventType;
import tools.jackson.databind.ObjectMapper;

@Component
public class PaymentEventConsumer {

	private final TransactionService transactionService;
	private final ObjectMapper objectMapper = new ObjectMapper();
	private final KafkaTemplate<Object, Object> kafkaTemplate;

	public PaymentEventConsumer(TransactionService transactionService, KafkaTemplate<Object, Object> kafkaTemplate) {
		this.transactionService = transactionService;
		this.kafkaTemplate = kafkaTemplate;
	}

	@RetryableTopic(attempts = "3", // Total retries
					backOff = @BackOff(delay = 5000),
					dltTopicSuffix = "-dlt")
	@KafkaListener(topics = KafkaTopic.PAYMENT_EVENTS, groupId = "transaction-group")
	public void consume(String message) {
		PaymentEvent event = objectMapper.readValue(message, PaymentEvent.class);
		if (event.getEventType() != PaymentEventType.PAYMENT_INITIATED) {
			return;
		}
		System.out.println("transaction amount is : " + event.getAmount());
		transactionService.processPaymentEvent(event);
	}
}