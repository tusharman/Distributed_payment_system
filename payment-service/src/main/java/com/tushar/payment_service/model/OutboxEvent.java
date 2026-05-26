package com.tushar.payment_service.model;

import java.time.LocalDateTime;

import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import dto.OutboxStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "outbox_event")
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    // Which aggregate this event belongs to
    private String aggregateId;   // paymentId

    private String aggregateType; // "PAYMENT"

    private String topic;         // kafka topic

    @Column(columnDefinition = "TEXT")
    private String payload;       // full event JSON

    @Enumerated(EnumType.STRING)
    private OutboxStatus status;  // NEW, SENT, RETRYING, FAILED

    private int retryCount;
    private LocalDateTime nextRetryAt;

    @CreationTimestamp
    private LocalDateTime createdAt;

    @UpdateTimestamp
    private LocalDateTime updatedAt;

	public OutboxEvent(String id, String aggregateId, String aggregateType, String topic, String payload,
			OutboxStatus status, int retryCount, LocalDateTime createdAt, LocalDateTime nextRetryAt, LocalDateTime updatedAt) {
		super();
		this.id = id;
		this.aggregateId = aggregateId;
		this.aggregateType = aggregateType;
		this.topic = topic;
		this.payload = payload;
		this.status = status;
		this.retryCount = retryCount;
		this.nextRetryAt = nextRetryAt;
		this.createdAt = createdAt;
		this.updatedAt = updatedAt;
	}

	public LocalDateTime getNextRetryAt() {
		return nextRetryAt;
	}

	public void setNextRetryAt(LocalDateTime localDateTime) {
		this.nextRetryAt = localDateTime;
	}

	public OutboxEvent() {
		super();
	}

	public String getId() {
		return id;
	}

	public void setId(String id) {
		this.id = id;
	}

	public String getAggregateId() {
		return aggregateId;
	}

	public void setAggregateId(String aggregateId) {
		this.aggregateId = aggregateId;
	}

	public String getAggregateType() {
		return aggregateType;
	}

	public void setAggregateType(String aggregateType) {
		this.aggregateType = aggregateType;
	}

	public String getTopic() {
		return topic;
	}

	public void setTopic(String topic) {
		this.topic = topic;
	}

	public String getPayload() {
		return payload;
	}

	public void setPayload(String payload) {
		this.payload = payload;
	}

	public OutboxStatus getStatus() {
		return status;
	}

	public void setStatus(OutboxStatus status) {
		this.status = status;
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

	public LocalDateTime getUpdatedAt() {
		return updatedAt;
	}

	public void setUpdatedAt(LocalDateTime updatedAt) {
		this.updatedAt = updatedAt;
	}
    
    

	
}
