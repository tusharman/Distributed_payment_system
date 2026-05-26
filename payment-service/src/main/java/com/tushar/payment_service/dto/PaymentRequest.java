package com.tushar.payment_service.dto;

public class PaymentRequest {
	 private String idempotencyKey;
	 private String senderId;
	 private String recieverId;
	 
	public PaymentRequest(String idempotencyKey, String senderId, String recieverId) {
		super();
		this.idempotencyKey = idempotencyKey;
		this.senderId = senderId;
		this.recieverId = recieverId;
	}
	public String getIdempotencyKey() {
		return idempotencyKey;
	}
	public void setIdempotencyKey(String idempotencyKey) {
		this.idempotencyKey = idempotencyKey;
	}
	public String getSenderId() {
		return senderId;
	}
	public void setSenderId(String senderId) {
		this.senderId = senderId;
	}
	public String getRecieverId() {
		return recieverId;
	}
	public void setRecieverId(String recieverId) {
		this.recieverId = recieverId;
	}
	 
	 
	 
}
