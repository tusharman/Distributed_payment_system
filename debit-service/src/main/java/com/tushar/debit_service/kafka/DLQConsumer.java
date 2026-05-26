package com.tushar.debit_service.kafka;

import java.time.LocalDateTime;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tushar.debit_service.model.FailedTransaction;
import com.tushar.debit_service.model.FailureType;
import com.tushar.debit_service.repository.FailedTransactionRespositoty;

import dto.PaymentEvent;
import dto.PaymentEventType;
import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class DLQConsumer {
	private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    private final FailedTransactionRespositoty failedTxnRepository;

    private static final int MAX_RETRY = 3;
    
    public DLQConsumer(ObjectMapper objectMapper, KafkaTemplate<String, PaymentEvent> kafkaTemplate,
			FailedTransactionRespositoty failedTxnRepository) {
		super();
		this.objectMapper = objectMapper;
		this.kafkaTemplate = kafkaTemplate;
		this.failedTxnRepository = failedTxnRepository;
	}


	@KafkaListener(topics = "debit-dlq",  groupId = "dlq-group")
    public void consume(String message,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String dlqTopic,
                        @Header(name = "kafka_dlt-original-topic", required = false) String originalTopic,
                        @Header(name = "kafka_dlt-exception-fqcn", required = false) String exClass,
                        @Header(name = "kafka_dlt-exception-message", required = false) String exMsg) {

        try {
            PaymentEvent event = objectMapper.readValue(message, PaymentEvent.class);

            FailureType type = classifyFailure(exClass, exMsg);

            saveFailedTxn(event, message, exMsg, type);

            if (type == FailureType.TRANSIENT) {
                retry(event, message, originalTopic != null ? originalTopic : dlqTopic);
            } else {
                handlePermanentFailure(event);
            }

        } catch (Exception e) {
            // log.error("DLQ parsing failed. Moving to manual review", e);
        }
    }
	
	private FailureType classifyFailure(String exClass, String exMsg) {

	    if (exClass == null) return FailureType.PERMANENT;

	    // Transient failures
	    if (exClass.contains("TimeoutException") ||
	        exClass.contains("ConnectException") ||
	        exClass.contains("SocketException")) {

	        return FailureType.TRANSIENT;
	    }

	    // Permanent failures
	    if (exClass.contains("IllegalArgumentException") ||
	        exClass.contains("JsonParseException")) {

	        return FailureType.PERMANENT;
	    }

	    // default
	    return FailureType.PERMANENT;
	}
	
	private void saveFailedTxn(PaymentEvent event,
            String payload,
            String error,
			FailureType type) {

		FailedTransaction failed = failedTxnRepository.findById(event.getPaymentId()).orElseGet(() -> {
			FailedTransaction newFailed = new FailedTransaction();
			newFailed.setTxnId(event.getPaymentId());
			newFailed.setCreatedAt(LocalDateTime.now());
			return newFailed;
		});

		failed.setPayload(payload);
		failed.setErrorReason(error);
		failed.setFailureType(type);
		failed.setStatus(type == FailureType.TRANSIENT ? "FAILED_RETRYABLE" : "FAILED_PERMANENT");

		failedTxnRepository.save(failed);
	}
	
	private void retry(PaymentEvent event, String message, String originalTopic) {

	    FailedTransaction failed = failedTxnRepository
	            .findById(event.getPaymentId())
	            .orElseThrow();

	    if (failed.getRetryCount() >= MAX_RETRY) {
	        failed.setStatus("MAX_RETRIES_EXCEEDED");
	        failedTxnRepository.save(failed);
	        return;
	    }

	    failed.setRetryCount(failed.getRetryCount() + 1);
	    failed.setStatus("RETRYING");
	
	    failedTxnRepository.save(failed);

	    String destination = originalTopic != null && !originalTopic.isBlank() ? originalTopic : getOriginalTopic();

	    kafkaTemplate.send(destination, event.getPaymentId(), event);
	}

	private String getOriginalTopic() {
		return "debit-topic";
	}
	
	private void handlePermanentFailure(PaymentEvent event) {

	  //  log.error("Permanent failure for txn {}", event.getPaymentId());

	    // Example: If credit failed → refund
	    if (event.getEventType() == PaymentEventType.CREDIT_FAILED) {
	        triggerCompensation(event);
	    }

	    // Mark for manual review
	    FailedTransaction failed = failedTxnRepository
	            .findById(event.getPaymentId())
	            .orElseThrow();

	    failed.setStatus("MANUAL");
	    failedTxnRepository.save(failed);
	}
	
	private void triggerCompensation(PaymentEvent event) {

	//    log.warn("Triggering refund for txn {}", event.getPaymentId());

	    kafkaTemplate.send(
	        "refund-topic",
	        event.getPaymentId(),
	        event
	    );
	}
	
	private String toJson(Object obj) {
	    try {
	        return objectMapper.writeValueAsString(obj);
	    } catch (Exception e) {
	        throw new RuntimeException(e);
	    }
	}
	
	private String getOriginalTopic(String dlqTopic) {
		return "debit-topic";
	}

}
