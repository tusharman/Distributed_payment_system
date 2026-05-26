package com.tushar.model;

import java.time.LocalDateTime;

import dto.PaymentEventType;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "notification_log")
public class NotificationLog {

    @Id
    private String id;

    private String paymentId;

    private String userId;

    private String channel;

    private String status;

    private String message;

    @Enumerated(EnumType.STRING)
    private PaymentEventType eventType;

    private int retryCount;

    private LocalDateTime createdAt;

	public NotificationLog(String id, String paymentId, String userId, String channel, String status, String message,
			PaymentEventType eventType, int retryCount, LocalDateTime createdAt) {
		super();
		this.id = id;
		this.paymentId = paymentId;
		this.userId = userId;
		this.channel = channel;
		this.status = status;
		this.message = message;
		this.eventType = eventType;
		this.retryCount = retryCount;
		this.createdAt = createdAt;
	}
	
	public NotificationLog() {
		super();
	}

	public String getId() {
		return id;
	}

	public void setId(String id) {
		this.id = id;
	}

	public String getPaymentId() {
		return paymentId;
	}

	public void setPaymentId(String paymentId) {
		this.paymentId = paymentId;
	}

	public String getUserId() {
		return userId;
	}

	public void setUserId(String userId) {
		this.userId = userId;
	}

	public String getChannel() {
		return channel;
	}

	public void setChannel(String channel) {
		this.channel = channel;
	}

	public String getStatus() {
		return status;
	}

	public void setStatus(String status) {
		this.status = status;
	}

	public String getMessage() {
		return message;
	}

	public void setMessage(String message) {
		this.message = message;
	}

	public PaymentEventType getEventType() {
		return eventType;
	}

	public void setEventType(PaymentEventType eventType) {
		this.eventType = eventType;
	}

	public int getRetryCount() {
		return retryCount;
	}

	public void setRetryCount(int retryCount) {
		this.retryCount = retryCount;
	}

	public LocalDateTime getCreatedAt() {
		return createdAt;
	}

	public void setCreatedAt(LocalDateTime createdAt) {
		this.createdAt = createdAt;
	}
    
    
    
}