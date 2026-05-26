package com.tushar.debit_service.kafka;

import java.time.LocalDateTime;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import com.tushar.debit_service.repository.AccountRepository;
import com.tushar.debit_service.service.DebitService;

import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentEventType;
import tools.jackson.databind.ObjectMapper;

@Component
public class DebitEventConsumer {

    private final AccountRepository accountRepository;

    private final DebitService debitService;
    private final KafkaTemplate<String, PaymentEvent> kafka;
    private final ObjectMapper objectMapper;
   
    public DebitEventConsumer(DebitService debitService, KafkaTemplate<String, PaymentEvent> kafka, ObjectMapper objectMapper, AccountRepository accountRepository) {
		super();
		this.debitService = debitService;
		this.kafka = kafka;
		this.objectMapper = objectMapper;
		this.accountRepository = accountRepository;
    }
    
	@KafkaListener(topics = KafkaTopic.DEBIT_EVENTS, groupId = "debit-group")
    public void consume(PaymentEvent event) {
			try {
				System.out.println("--------------------In debit service consume ; " + event.getPaymentId());
	            boolean success = debitService.processDebit(event);            
	            if (success) {
	                sendEvent(event, PaymentEventType.DEBIT_SUCCESS, 0);
	            } else {
	            	sendEvent(event, PaymentEventType.DEBIT_FAILED, 0);
	            }
	        } catch (Exception ex) {
	        	sendEvent(event, PaymentEventType.DEBIT_FAILED, event.getRetryCount() + 1);
	        } 
    }
	
	private void sendEvent(PaymentEvent event, PaymentEventType eventType, int retryCount) {
		kafka.send("payment-events",
                event.getPaymentId(),
                new PaymentEvent(
                    event.getPaymentId(),
                    eventType,
                    event.getSenderId(),
                    event.getReceiverId(),
                    event.getAmount(),
                    retryCount,
                    LocalDateTime.now()
                ));
	}
}
