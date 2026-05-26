package com.tushar.payment_service.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.tushar.payment_service.repository.PaymentRepository;

import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentState;

@Service
public class OrchestratorService {
	private PaymentRepository repository;
	private KafkaTemplate<Object, Object> kafkaTemplate;

	public OrchestratorService(PaymentRepository repository, KafkaTemplate<Object, Object> kafkaTemplate) {
		super();
		this.repository = repository;
		this.kafkaTemplate = kafkaTemplate;
	}

	public void handleEvent(PaymentEvent event) {
		if (event == null || event.getEventType() == null) {
			System.err.println("Orchestrator received invalid event: null or missing event type");
			return;
		}

		switch (event.getEventType()) {
		case PAYMENT_INITIATED -> handlePaymentInitiated(event);
		case DEBIT_SUCCESS -> handleDebitSuccess(event);
		case DEBIT_FAILED -> handleDebitFailed(event);
		case CREDIT_SUCCESS -> handleCreditSuccess(event);
		case CREDIT_FAILED -> handleCreditFailed(event);
		case REFUND_SUCCESS -> handleRefundSuccess(event);
		case PAYMENT_FAILED -> handlePaymentFailed(event);
		case REFUND_FAILED -> handleRefundFailed(event);
		default -> handleUnsupportedEvent(event);
		}
	}

	private void handleUnsupportedEvent(PaymentEvent event) {
		System.err.println("Unsupported orchestrator event type: " + event.getEventType());
	}

	private void handlePaymentInitiated(PaymentEvent event) {
		int updated = repository.updateState(event.getPaymentId(), PaymentState.INITIATED,
				PaymentState.DEBIT_INITIATED);
		if (updated == 0)
			return;
		kafkaTemplate.send(KafkaTopic.DEBIT_EVENTS, event.getPaymentId(), event);
	}

	private void handleDebitSuccess(PaymentEvent event) {
		int updated = repository.updateState(event.getPaymentId(), PaymentState.DEBIT_INITIATED,
		        PaymentState.DEBIT_SUCCESS);
		if (updated == 0) return;

		updated = repository.updateState(event.getPaymentId(), PaymentState.DEBIT_SUCCESS,
		        PaymentState.CREDIT_INITIATED);
		if (updated == 0) return;

		kafkaTemplate.send(KafkaTopic.CREDIT_EVENTS, event.getPaymentId(), event);
	}

	private void handleDebitFailed(PaymentEvent event) {
		repository.updateState(event.getPaymentId(), PaymentState.DEBIT_INITIATED,
		        PaymentState.DEBIT_FAILED);
	}

	private void handleCreditSuccess(PaymentEvent event) {
		int updated = repository.updateState(event.getPaymentId(), PaymentState.CREDIT_INITIATED,
		        PaymentState.CREDIT_SUCCESS);
		if (updated == 0) return;

		repository.updateState(event.getPaymentId(), PaymentState.CREDIT_SUCCESS,
		        PaymentState.COMPLETED);
	}

	private void handleCreditFailed(PaymentEvent event) {
		int updated = repository.updateState(event.getPaymentId(), PaymentState.CREDIT_INITIATED,
		        PaymentState.CREDIT_FAILED);
		if (updated == 0) return;

		updated = repository.updateState(event.getPaymentId(), PaymentState.CREDIT_FAILED,
		        PaymentState.REFUND_INITIATED);
		if (updated == 0) return;

		kafkaTemplate.send(KafkaTopic.REFUND_EVENT, event.getPaymentId(), event);
	}

	private void handlePaymentFailed(PaymentEvent event) {
		if (repository.updateState(event.getPaymentId(), PaymentState.INITIATED, PaymentState.FAILED) != 0)
			return;

		if (repository.updateState(event.getPaymentId(), PaymentState.DEBIT_INITIATED, PaymentState.FAILED) != 0)
			return;

		if (repository.updateState(event.getPaymentId(), PaymentState.DEBIT_SUCCESS, PaymentState.FAILED) != 0)
			return;

		if (repository.updateState(event.getPaymentId(), PaymentState.CREDIT_INITIATED, PaymentState.FAILED) != 0)
			return;

		repository.updateState(event.getPaymentId(), PaymentState.CREDIT_SUCCESS, PaymentState.FAILED);
	}

	private void handleRefundFailed(PaymentEvent event) {
		repository.updateState(event.getPaymentId(), PaymentState.REFUND_INITIATED,
		        PaymentState.REFUND_FAILED);
	}

	private void handleRefundSuccess(PaymentEvent event) {
		int updated = repository.updateState(event.getPaymentId(), PaymentState.REFUND_INITIATED,
		        PaymentState.REFUND_SUCCESS);
		if (updated == 0) return;

		repository.updateState(event.getPaymentId(), PaymentState.REFUND_SUCCESS,
		        PaymentState.FAILED);
	}
}
