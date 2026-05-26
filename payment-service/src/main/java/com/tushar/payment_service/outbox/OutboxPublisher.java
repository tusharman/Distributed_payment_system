package com.tushar.payment_service.outbox;

import java.time.LocalDateTime;
import java.util.List;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tushar.payment_service.model.OutboxEvent;
import com.tushar.payment_service.repository.OutboxRepository;

import dto.KafkaTopic;
import dto.OutboxStatus;
import dto.PaymentEvent;
import jakarta.transaction.Transactional;

@Component
public class OutboxPublisher {

	private final OutboxRepository outboxRepository;
	private final KafkaTemplate<Object, Object> kafkaTemplate;
	private final ObjectMapper objectMapper;

	public OutboxPublisher(OutboxRepository outboxRepository, KafkaTemplate<Object, Object> kafkaTemplate,
			ObjectMapper objectMapper) {
		this.outboxRepository = outboxRepository;
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
	}

	private static final int MAX_RETRY = 3;

	@Scheduled(fixedDelay = 20000)
	@Transactional
	public void publishEvents() {

		List<OutboxEvent> events = outboxRepository.findAndLockNewEvents();

		for (OutboxEvent event : events) {
			try {
				// 1. Convert payload → object
				PaymentEvent paymentEvent = objectMapper.readValue(event.getPayload(), PaymentEvent.class);

// 2. Publish to Kafka with paymentId key and topic metadata
			String topic = event.getTopic() != null ? event.getTopic() : KafkaTopic.PAYMENT_EVENTS;
			String key = paymentEvent.getPaymentId() != null ? paymentEvent.getPaymentId() : paymentEvent.getEventId();
				kafkaTemplate.send(topic, key, paymentEvent).get();

				// 3. Mark success
				event.setStatus(OutboxStatus.SENT);
				event.setRetryCount(0);
				event.setNextRetryAt(null);
				
				System.out.println("event sent successfully");

			//	log.info("Event sent successfully: {}", event.getId());

			} catch (Exception ex) {
				handleFailure(event, ex);
			}
			outboxRepository.save(event);
		}
	}

	private void handleFailure(OutboxEvent event, Exception ex) {

		int retry = event.getRetryCount() + 1;
		event.setRetryCount(retry);

		// log.error("Failed to publish event: {}, retry: {}, error: {}", event.getId(), retry, ex.getMessage());

		if (retry >= MAX_RETRY) {

			// ❌ Final failure → DLQ
			event.setStatus(OutboxStatus.FAILED);

			String key = event.getAggregateId() != null ? event.getAggregateId() : event.getId();
			kafkaTemplate.send(KafkaTopic.PAYMENT_DLT, key, event.getPayload());

			// log.error("Moved to DLQ: {}", event.getId());

		} else {
			// 🔁 Retry later
			event.setStatus(OutboxStatus.RETRYING);
			event.setNextRetryAt(calculateNextRetry(retry));

		//	log.info("Scheduled retry for event: {} at {}", event.getId(), event.getNextRetryAt());
		}
	}

	private LocalDateTime calculateNextRetry(int retryCount) {

		// exponential backoff: 5s, 10s, 20s
		long delaySeconds = (long) Math.pow(2, retryCount) * 5;

		return LocalDateTime.now().plusSeconds(delaySeconds);
	}

}