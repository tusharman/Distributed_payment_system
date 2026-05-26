package com.tushar.credit_service.kafka;

import java.time.LocalDateTime;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.tushar.credit_service.service.CreditService;

import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentEventType;

@Component
public class CreditConsumer {

	private final CreditService creditService;
	private final KafkaTemplate<String, PaymentEvent> kafka;

	public CreditConsumer(CreditService creditService, KafkaTemplate<String, PaymentEvent> kafka) {
		this.creditService = creditService;
		this.kafka = kafka;
	}

	@KafkaListener(topics = KafkaTopic.CREDIT_EVENTS, groupId = "credit-group")
	public void consume(PaymentEvent event) {

		try {
			boolean success = creditService.processCredit(event);

			if (success) {
				publish(event, PaymentEventType.CREDIT_SUCCESS);
			} else {
				publish(event, PaymentEventType.CREDIT_FAILED);
			}

		} catch (Exception ex) {
			publish(event, PaymentEventType.CREDIT_FAILED);
		}
	}

	private void publish(PaymentEvent event, PaymentEventType type) {

		PaymentEvent newEvent = new PaymentEvent(event.getPaymentId(), type, event.getSenderId(), event.getReceiverId(),
				event.getAmount(), event.getRetryCount(), LocalDateTime.now());

		kafka.send(KafkaTopic.PAYMENT_EVENTS, event.getPaymentId(), newEvent);
	}
}