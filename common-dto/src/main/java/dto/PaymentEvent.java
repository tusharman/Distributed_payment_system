package dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public class PaymentEvent {

	private String paymentId;
	private PaymentEventType eventType;

	private String senderId;
	private String receiverId;

	private BigDecimal amount;

	private int retryCount;
	private String eventId;
	private String correlationId;
	private String causationId;
	private String sourceService;
	private int eventVersion;

	private LocalDateTime createdAt;

	public PaymentEvent(String paymentId, PaymentEventType eventType, String senderId, String receiverId,
			BigDecimal amount, int retryCount, LocalDateTime createdAt) {
		super();
		this.paymentId = paymentId;
		this.eventType = eventType;
		this.senderId = senderId;
		this.receiverId = receiverId;
		this.amount = amount;
		this.retryCount = retryCount;
		this.createdAt = createdAt;
	}


	public PaymentEvent() {
		super();
	}

	public String getPaymentId() {
		return paymentId;
	}

	public void setPaymentId(String paymentId) {
		this.paymentId = paymentId;
	}

	public PaymentEventType getEventType() {
		return eventType;
	}

	public void setEventType(PaymentEventType eventType) {
		this.eventType = eventType;
	}

	public String getSenderId() {
		return senderId;
	}

	public void setSenderId(String senderId) {
		this.senderId = senderId;
	}

	public String getReceiverId() {
		return receiverId;
	}

	public void setReceiverId(String receiverId) {
		this.receiverId = receiverId;
	}

	public BigDecimal getAmount() {
		return amount;
	}

	public void setAmount(BigDecimal amount) {
		this.amount = amount;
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

	public String getEventId() {
		return eventId;
	}

	public void setEventId(String eventId) {
		this.eventId = eventId;
	}

	public String getCorrelationId() {
		return correlationId;
	}

	public void setCorrelationId(String correlationId) {
		this.correlationId = correlationId;
	}

	public String getCausationId() {
		return causationId;
	}

	public void setCausationId(String causationId) {
		this.causationId = causationId;
	}

	public String getSourceService() {
		return sourceService;
	}

	public void setSourceService(String sourceService) {
		this.sourceService = sourceService;
	}

	public int getEventVersion() {
		return eventVersion;
	}

	public void setEventVersion(int eventVersion) {
		this.eventVersion = eventVersion;
	}

	@Override
	public String toString() {
		return "PaymentEvent [eventId=" + eventId + ", paymentId=" + paymentId + ", eventType=" + eventType
				+ ", senderId=" + senderId + ", receiverId=" + receiverId + ", amount=" + amount
				+ ", retryCount=" + retryCount + ", correlationId=" + correlationId + ", causationId="
				+ causationId + ", sourceService=" + sourceService + ", eventVersion=" + eventVersion
				+ ", createdAt=" + createdAt + "]";
	}

}
