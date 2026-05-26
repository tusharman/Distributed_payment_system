package com.tushar.transaction_service.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.tushar.transaction_service.model.Transaction;
import com.tushar.transaction_service.repository.TransactionRepository;

import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentEventType;
import dto.PaymentState;
import tools.jackson.databind.ObjectMapper;

@Service
public class TransactionService {

	private final TransactionRepository repository;
	private final KafkaTemplate<Object, Object> kafkaTemplate;
	private final ObjectMapper objectMapper;
	
	
	public TransactionService(TransactionRepository repository,
							  KafkaTemplate<Object, Object> kafkaTemplate,
							  ObjectMapper objectMapper) {
		this.repository = repository;
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
	}

	public void processPaymentEvent(PaymentEvent event) {
		System.out.println("Transaction begings");

		if (repository.existsByPaymentId(event.getPaymentId())) {
			System.out.println("Event already exists");
			return;
		}
		Transaction tx = new Transaction();
		tx.setPaymentId(event.getPaymentId());
		tx.setAmount(event.getAmount());
		try {
			tx.setStatus(PaymentState.SUCCESS);
			repository.save(tx);
			sendEvent(event, PaymentEventType.PAYMENT_SUCCESS, PaymentState.SUCCESS);
		} catch (RuntimeException e) {
			tx.setStatus(PaymentState.FAILED);
			repository.save(tx);
			sendEvent(event, PaymentEventType.PAYMENT_FAILED, PaymentState.FAILED);
			System.out.println("Transaction failed : "+e);
		}
		System.out.println("✅ Transaction saved for payment: " + event.getPaymentId() + "amount : "+event.getAmount());
	}
	
	private void sendEvent(PaymentEvent event, PaymentEventType type, PaymentState status) {
		try {
			
			PaymentEvent newEvent = new PaymentEvent(event.getTransactionId(),type, event.getPaymentId(), event.getAmount(), status);
			
			String json = objectMapper.writeValueAsString(newEvent);
			String topic = type == PaymentEventType.PAYMENT_SUCCESS ? KafkaTopic.PAYMENT_SUCCESS : KafkaTopic.PAYMENT_FAILED;
			kafkaTemplate.send(topic, event.getPaymentId(), json);
			System.out.println("Event send succesfully");
		} catch (RuntimeException e) {
			System.out.println("Failed to send event : " +e);
		}
	}
}