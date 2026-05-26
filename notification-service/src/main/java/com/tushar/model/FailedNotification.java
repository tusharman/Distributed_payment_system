package com.tushar.model;

import java.time.LocalDateTime;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;

@Entity
@Table(name = "failed_notification")
public class FailedNotification {

    @Id
    private String id;

    private String paymentId;

    private String reason;

    @Lob
    private String payload;

    private LocalDateTime createdAt;

	public FailedNotification(String id, String paymentId, String reason, String payload, LocalDateTime createdAt) {
		super();
		this.id = id;
		this.paymentId = paymentId;
		this.reason = reason;
		this.payload = payload;
		this.createdAt = createdAt;
	}

	public FailedNotification() {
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

	public String getReason() {
		return reason;
	}

	public void setReason(String reason) {
		this.reason = reason;
	}

	public String getPayload() {
		return payload;
	}

	public void setPayload(String payload) {
		this.payload = payload;
	}

	public LocalDateTime getCreatedAt() {
		return createdAt;
	}

	public void setCreatedAt(LocalDateTime createdAt) {
		this.createdAt = createdAt;
	}
    
    
    
}
