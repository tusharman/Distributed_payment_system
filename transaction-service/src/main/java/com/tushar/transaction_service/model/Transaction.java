package com.tushar.transaction_service.model;


import dto.PaymentState;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import lombok.*;

@Entity
@Data
public class Transaction {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String paymentId;

    private Double amount;

    @Enumerated(EnumType.STRING)
    private PaymentState status;

	public Transaction(Long id, String paymentId, Double amount, PaymentState status) {
		super();
		this.id = id;
		this.paymentId = paymentId;
		this.amount = amount;
		this.status = status;
	}

	public Transaction() {
		super();
	}

	public Long getId() {
		return id;
	}

	public void setId(Long id) {
		this.id = id;
	}

	public String getPaymentId() {
		return paymentId;
	}

	public void setPaymentId(String paymentId) {
		this.paymentId = paymentId;
	}

	public Double getAmount() {
		return amount;
	}

	public void setAmount(Double amount) {
		this.amount = amount;
	}

	public PaymentState getStatus() {
		return status;
	}

	public void setStatus(PaymentState status) {
		this.status = status;
	}
    
    
}
