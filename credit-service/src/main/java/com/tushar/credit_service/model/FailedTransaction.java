package com.tushar.credit_service.model;

import java.time.LocalDateTime;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;

@Entity
public class FailedTransaction {

    @Id
    private String txnId;

    @Lob
    private String payload;

    private String errorReason;

    @Enumerated(EnumType.STRING)
    private FailureType failureType; // TRANSIENT / PERMANENT

    private int retryCount;

    private String status; // FAILED / RETRYING / MANUAL

    private LocalDateTime createdAt;

	public FailedTransaction(String txnId, String payload, String errorReason, FailureType failureType, int retryCount,
			String status, LocalDateTime createdAt) {
		super();
		this.txnId = txnId;
		this.payload = payload;
		this.errorReason = errorReason;
		this.failureType = failureType;
		this.retryCount = retryCount;
		this.status = status;
		this.createdAt = createdAt;
	}
	

	public FailedTransaction() {
		super();
	}

	public String getTxnId() {
		return txnId;
	}

	public void setTxnId(String txnId) {
		this.txnId = txnId;
	}

	public String getPayload() {
		return payload;
	}

	public void setPayload(String payload) {
		this.payload = payload;
	}

	public String getErrorReason() {
		return errorReason;
	}

	public void setErrorReason(String errorReason) {
		this.errorReason = errorReason;
	}

	public FailureType getFailureType() {
		return failureType;
	}

	public void setFailureType(FailureType failureType) {
		this.failureType = failureType;
	}

	public int getRetryCount() {
		return retryCount;
	}

	public void setRetryCount(int retryCount) {
		this.retryCount = retryCount;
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
