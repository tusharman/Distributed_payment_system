package com.tushar.transaction_service.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentEventType;
import dto.PaymentState;

@Component
public class DLQConsumer {
	
	private final KafkaTemplate<Object, Object> kafkaTemplate;
	
	public DLQConsumer(KafkaTemplate<Object, Object> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}
	
	@KafkaListener(topics = KafkaTopic.PAYMENT_DLT, groupId = "transaction-group-dlt")
	public void handleDLQ(PaymentEvent event) {
	    System.out.println("💀 DLQ Message Received: " + event);
	    PaymentEvent paymentEvent = new PaymentEvent(
	    		event.getTransactionId(),
                PaymentEventType.PAYMENT_FAILED,
                event.getPaymentId(),
                event.getAmount(),
                PaymentState.FAILED
        );

	    kafkaTemplate.send(KafkaTopic.PAYMENT_EVENTS, paymentEvent.getPaymentId(), paymentEvent);
	}
}
