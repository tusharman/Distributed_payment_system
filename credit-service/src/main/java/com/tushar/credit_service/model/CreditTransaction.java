package com.tushar.credit_service.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

@Entity
@Table(name = "credit_transaction",
       uniqueConstraints = @UniqueConstraint(columnNames = "paymentId"))
public class CreditTransaction {

    @Id
    private String id;

    private String paymentId;

    private String userId; // receiver

    private BigDecimal amount;

    private String status; // SUCCESS / FAILED

    private LocalDateTime createdAt;

	public CreditTransaction(String id, String paymentId, String userId, BigDecimal amount, String status,
			LocalDateTime createdAt) {
		super();
		this.id = id;
		this.paymentId = paymentId;
		this.userId = userId;
		this.amount = amount;
		this.status = status;
		this.createdAt = createdAt;
	}

	public CreditTransaction() {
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

	public BigDecimal getAmount() {
		return amount;
	}

	public void setAmount(BigDecimal amount) {
		this.amount = amount;
	}

	public String getStatus() {
		return status;
	}

	public void setStatus(String status) {
		this.status = status;
	}

	public LocalDateTime getCreatedAt() {
		return createdAt;
	}

	public void setCreatedAt(LocalDateTime createdAt) {
		this.createdAt = createdAt;
	}
    
    
}

