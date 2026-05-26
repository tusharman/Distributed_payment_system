package com.tushar.payment_service.service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tushar.payment_service.dto.PaymentRequest;
import com.tushar.payment_service.model.OutboxEvent;
import com.tushar.payment_service.model.Payment;
import com.tushar.payment_service.repository.OutboxRepository;
import com.tushar.payment_service.repository.PaymentRepository;

import dto.KafkaTopic;
import dto.OutboxStatus;
import dto.PaymentEvent;
import dto.PaymentEventType;
import dto.PaymentState;
import jakarta.transaction.Transactional;

@Service
public class PaymentService {

	private PaymentRepository paymentRepo;
	private OutboxRepository outboxRepo;
	private ObjectMapper objectMapper;

	public PaymentService(PaymentRepository paymentRepo,
			OutboxRepository outboxRepo, ObjectMapper objectMapper) {
		super();
		this.paymentRepo = paymentRepo;
		this.outboxRepo = outboxRepo;
		this.objectMapper = objectMapper;
	}

	@Transactional
	public Payment createPayment(BigDecimal amount, PaymentRequest request) {
		if(paymentRepo.existsByIdempotencyKey(request.getIdempotencyKey())) {
			throw new RuntimeException("Duplicate key");
		}
		System.out.println("Payment started");

		// 1. Save Payment
		Payment payment = new Payment();
		payment.setState(PaymentState.INITIATED);
		payment.setIdempotencyKey(request.getIdempotencyKey());
		payment.setAmount(amount);
		paymentRepo.save(payment);
		String paymentId = payment.getId();

		// 2. Create Event
		PaymentEvent event = new PaymentEvent(paymentId,
											  PaymentEventType.PAYMENT_INITIATED,
											  request.getSenderId(),
											  request.getRecieverId(),
											  amount,
											  0,
											  LocalDateTime.now());
		event.setEventId(UUID.randomUUID().toString());
		event.setCorrelationId(paymentId);
		event.setCausationId(event.getEventId());
		event.setSourceService("payment-service");
		event.setEventVersion(1);

		// 3. Save Outbox
		try {
			OutboxEvent outbox = new OutboxEvent();
			outbox.setAggregateId(paymentId);
			outbox.setAggregateType("PAYMENT");
			outbox.setTopic(KafkaTopic.PAYMENT_EVENTS);
			outbox.setPayload(objectMapper.writeValueAsString(event));
			outbox.setStatus(OutboxStatus.NEW);
			outbox.setRetryCount(0);
			outbox.setCreatedAt(LocalDateTime.now());
			outbox.setUpdatedAt(LocalDateTime.now());

			outboxRepo.save(outbox);

		} catch (Exception e) {
			throw new RuntimeException("Failed to serialize event", e);
		}

		return payment;
	}

}
