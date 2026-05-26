# Production Standardization: Implementation Patches & Code Changes

This document provides concrete code changes to address the critical and high-priority issues identified in `PRODUCTION_READINESS_REPORT.md`.

---

## Patch 1: Add Outbox Pattern to Debit Service

### File: `debit-service/pom.xml`
Add JSON binding:
```xml
<dependency>
  <groupId>com.fasterxml.jackson.core</groupId>
  <artifactId>jackson-databind</artifactId>
</dependency>
```

### File: `debit-service/src/main/java/com/tushar/debit_service/model/DebitOutboxEvent.java` (NEW)

```java
package com.tushar.debit_service.model;

import java.time.LocalDateTime;
import jakarta.persistence.*;
import dto.OutboxStatus;

@Entity
@Table(name = "debit_outbox_event")
public class DebitOutboxEvent {
    
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;
    
    private String aggregateId;  // paymentId
    private String aggregateType; // "DEBIT"
    private String topic;         // "payment-events"
    
    @Column(columnDefinition = "TEXT")
    private String payload;
    
    @Enumerated(EnumType.STRING)
    private OutboxStatus status;  // NEW, SENT, RETRYING, FAILED
    
    private int retryCount;
    private LocalDateTime nextRetryAt;
    
    @CreationTimestamp
    private LocalDateTime createdAt;
    
    @UpdateTimestamp
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters...
    
    public DebitOutboxEvent(String aggregateId, String topic, String payload) {
        this.aggregateId = aggregateId;
        this.aggregateType = "DEBIT";
        this.topic = topic;
        this.payload = payload;
        this.status = OutboxStatus.NEW;
        this.retryCount = 0;
        this.createdAt = LocalDateTime.now();
    }
    
    public DebitOutboxEvent() {}
    
    // ... getters/setters omitted for brevity
}
```

### File: `debit-service/src/main/java/com/tushar/debit_service/repository/DebitOutboxRepository.java` (NEW)

```java
package com.tushar.debit_service.repository;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import com.tushar.debit_service.model.DebitOutboxEvent;
import jakarta.transaction.Transactional;

public interface DebitOutboxRepository extends JpaRepository<DebitOutboxEvent, String> {
    
    @Query("SELECT d FROM DebitOutboxEvent d WHERE d.status IN ('NEW', 'RETRYING')")
    List<DebitOutboxEvent> findAndLockNewEvents();
    
    @Transactional
    @Modifying
    @Query("DELETE FROM DebitOutboxEvent d WHERE d.status = 'SENT'")
    void deleteSentEvents();
}
```

### File: `debit-service/src/main/java/com/tushar/debit_service/outbox/DebitOutboxPublisher.java` (NEW)

```java
package com.tushar.debit_service.outbox;

import java.time.LocalDateTime;
import java.util.List;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tushar.debit_service.model.DebitOutboxEvent;
import com.tushar.debit_service.repository.DebitOutboxRepository;
import dto.OutboxStatus;
import dto.PaymentEvent;
import jakarta.transaction.Transactional;

@Component
public class DebitOutboxPublisher {
    
    private final DebitOutboxRepository outboxRepository;
    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private static final int MAX_RETRY = 3;
    
    public DebitOutboxPublisher(DebitOutboxRepository outboxRepository,
                               KafkaTemplate<String, PaymentEvent> kafkaTemplate,
                               ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }
    
    @Scheduled(fixedDelay = 20000)
    @Transactional
    public void publishEvents() {
        List<DebitOutboxEvent> events = outboxRepository.findAndLockNewEvents();
        
        for (DebitOutboxEvent event : events) {
            try {
                PaymentEvent paymentEvent = objectMapper.readValue(event.getPayload(), 
                                                                    PaymentEvent.class);
                
                String topic = event.getTopic() != null ? event.getTopic() : "payment-events";
                String key = paymentEvent.getPaymentId() != null ? paymentEvent.getPaymentId() 
                                                                 : paymentEvent.getEventId();
                
                kafkaTemplate.send(topic, key, paymentEvent).get();
                
                event.setStatus(OutboxStatus.SENT);
                event.setRetryCount(0);
                event.setNextRetryAt(null);
                
            } catch (Exception ex) {
                handleFailure(event, ex);
            }
            outboxRepository.save(event);
        }
    }
    
    private void handleFailure(DebitOutboxEvent event, Exception ex) {
        int retry = event.getRetryCount() + 1;
        event.setRetryCount(retry);
        
        if (retry >= MAX_RETRY) {
            event.setStatus(OutboxStatus.FAILED);
            // Send to DLQ or alert
        } else {
            event.setStatus(OutboxStatus.RETRYING);
            event.setNextRetryAt(calculateNextRetry(retry));
        }
    }
    
    private LocalDateTime calculateNextRetry(int retryCount) {
        long delaySeconds = (long) Math.pow(2, retryCount) * 5;
        return LocalDateTime.now().plusSeconds(delaySeconds);
    }
}
```

### File: `debit-service/src/main/java/com/tushar/debit_service/kafka/DebitEventConsumer.java` (MODIFIED)

**Change: Replace direct Kafka send with outbox save**

```java
// BEFORE
private void sendEvent(PaymentEvent event, PaymentEventType eventType, int retryCount) {
    kafka.send("payment-events",
                event.getPaymentId(),
                new PaymentEvent(...));
}

// AFTER
@Autowired
private DebitOutboxRepository outboxRepository;

private void sendEvent(PaymentEvent event, PaymentEventType eventType, int retryCount) {
    ObjectMapper mapper = new ObjectMapper();
    PaymentEvent responseEvent = new PaymentEvent(
        event.getPaymentId(),
        eventType,
        event.getSenderId(),
        event.getReceiverId(),
        event.getAmount(),
        retryCount,
        LocalDateTime.now()
    );
    
    try {
        String payload = mapper.writeValueAsString(responseEvent);
        DebitOutboxEvent outboxEvent = new DebitOutboxEvent(
            event.getPaymentId(),
            "payment-events",
            payload
        );
        outboxRepository.save(outboxEvent);
    } catch (Exception e) {
        throw new RuntimeException("Failed to save outbox event", e);
    }
}
```

---

## Patch 2: Add Observability (Spring Boot Actuator + Micrometer + Sleuth)

### All services: `pom.xml` (Add dependencies)

```xml
<!-- Actuator -->
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>

<!-- Prometheus metrics -->
<dependency>
  <groupId>io.micrometer</groupId>
  <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>

<!-- Distributed tracing -->
<dependency>
  <groupId>org.springframework.cloud</groupId>
  <artifactId>spring-cloud-starter-sleuth</artifactId>
  <version>4.0.3</version>
</dependency>

<!-- Jaeger/Zipkin export -->
<dependency>
  <groupId>io.micrometer</groupId>
  <artifactId>micrometer-tracing-bridge-brave</artifactId>
  <version>1.1.5</version>
</dependency>

<!-- JSON Logging -->
<dependency>
  <groupId>net.logstash.logback</groupId>
  <artifactId>logstash-logback-encoder</artifactId>
  <version>7.3</version>
</dependency>
```

### All services: `src/main/resources/application.properties` (Add/update)

```properties
# Actuator
management.endpoints.web.exposure.include=health,metrics,prometheus
management.endpoint.health.show-details=when-authorized
management.health.livenessState.enabled=true
management.health.readinessState.enabled=true

# Metrics
management.metrics.export.prometheus.enabled=true
management.metrics.tags.application=${spring.application.name}
management.metrics.tags.environment=${ENVIRONMENT:dev}

# Sleuth + Jaeger
spring.sleuth.enabled=true
spring.sleuth.sampler.probability=1.0
spring.zipkin.base-url=${ZIPKIN_URL:http://localhost:9411}
spring.zipkin.sender.type=web

# JSON Logging
logging.pattern.console=%d{yyyy-MM-dd HH:mm:ss} [%thread] %-5level %logger{36} - %X{traceId} - %msg%n
```

### All services: `src/main/resources/logback-spring.xml` (NEW)

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <include resource="org/springframework/boot/logging/logback/defaults.xml"/>
  <include resource="org/springframework/boot/logging/logback/console-appender.xml"/>
  
  <!-- JSON encoder for ELK/CloudWatch -->
  <appender name="CONSOLE_JSON" class="ch.qos.logback.core.ConsoleAppender">
    <encoder class="net.logstash.logback.encoder.LogstashEncoder">
      <customFields>{"app":"${spring.application.name}"}</customFields>
    </encoder>
  </appender>
  
  <!-- Root logger -->
  <root level="INFO">
    <appender-ref ref="CONSOLE_JSON"/>
  </root>
  
  <!-- Spring logs -->
  <logger name="org.springframework" level="WARN"/>
  <logger name="com.tushar" level="DEBUG"/>
</configuration>
```

---

## Patch 3: Add Security (Input Validation & Secrets)

### `payment-service/src/main/java/com/tushar/payment_service/dto/PaymentRequest.java` (MODIFIED)

```java
package com.tushar.payment_service.dto;

import jakarta.validation.constraints.NotBlank;

public class PaymentRequest {
    
    @NotBlank(message = "Idempotency key is required")
    private String idempotencyKey;
    
    @NotBlank(message = "Sender ID is required")
    private String senderId;
    
    @NotBlank(message = "Receiver ID is required")
    private String recieverId;
    
    public PaymentRequest(String idempotencyKey, String senderId, String recieverId) {
        this.idempotencyKey = idempotencyKey;
        this.senderId = senderId;
        this.recieverId = recieverId;
    }
    
    // getters/setters...
}
```

### `payment-service/src/main/java/com/tushar/payment_service/controller/PaymentController.java` (MODIFIED)

```java
package com.tushar.payment_service.controller;

import java.math.BigDecimal;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import org.springframework.web.bind.annotation.*;
import com.tushar.payment_service.dto.PaymentRequest;
import com.tushar.payment_service.model.Payment;
import com.tushar.payment_service.service.PaymentService;

@RestController
@RequestMapping("/payments")
public class PaymentController {
    
    private final PaymentService service;
    
    public PaymentController(PaymentService service) {
        this.service = service;
    }
    
    @PostMapping
    public Payment createPayment(
        @Positive(message = "Amount must be positive") 
        @RequestParam BigDecimal amount,
        
        @Valid 
        @RequestBody PaymentRequest request
    ) {
        return service.createPayment(amount, request);
    }
    
    @ExceptionHandler(Exception.class)
    public ErrorResponse handleException(Exception ex) {
        return new ErrorResponse(400, ex.getMessage());
    }
}

class ErrorResponse {
    public int status;
    public String message;
    
    public ErrorResponse(int status, String message) {
        this.status = status;
        this.message = message;
    }
}
```

### All services: `src/main/resources/application.properties` (Update DB/Kafka config)

```properties
# Use environment variables (must be set before startup)
spring.datasource.url=${DB_URL:jdbc:mysql://localhost:3306/payment_db}
spring.datasource.username=${DB_USER:root}
spring.datasource.password=${DB_PASSWORD:root}

spring.kafka.bootstrap-servers=${KAFKA_BROKERS:localhost:9092}
spring.kafka.security.protocol=${KAFKA_SECURITY_PROTOCOL:PLAINTEXT}
spring.kafka.properties.sasl.mechanism=${KAFKA_SASL_MECHANISM:PLAIN}
spring.kafka.properties.sasl.jaas.config=${KAFKA_SASL_JAAS_CONFIG:}
```

### Setup in Docker/K8s (example)

```bash
# Local dev with env file
export DB_USER=secure_user
export DB_PASSWORD=$(openssl rand -base64 16)
export KAFKA_BROKERS=kafka:9092
export KAFKA_SECURITY_PROTOCOL=SASL_SSL
export KAFKA_SASL_JAAS_CONFIG='org.apache.kafka.common.security.plain.PlainLoginModule required username="kafka_user" password="kafka_pass";'

# Start service
java -jar payment-service.jar
```

---

## Patch 4: Add Refund Service Consumer (NEW)

### Create: `refund-service/pom.xml`, `src/main/java/.../RefundServiceApplication.java`, etc.

Or integrate into credit-service:

### File: `credit-service/src/main/java/com/tushar/credit_service/kafka/RefundEventConsumer.java` (NEW)

```java
package com.tushar.credit_service.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import com.tushar.credit_service.model.Account;
import com.tushar.credit_service.service.CreditService;
import dto.KafkaTopic;
import dto.PaymentEvent;
import dto.PaymentEventType;
import java.time.LocalDateTime;

@Component
public class RefundEventConsumer {
    
    private final CreditService creditService;
    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    
    public RefundEventConsumer(CreditService creditService,
                               KafkaTemplate<String, PaymentEvent> kafkaTemplate) {
        this.creditService = creditService;
        this.kafkaTemplate = kafkaTemplate;
    }
    
    @KafkaListener(topics = "refund-topic", groupId = "refund-group")
    public void consume(PaymentEvent event) {
        try {
            // Add balance back to sender (refund)
            boolean success = creditService.processCredit(new PaymentEvent(
                event.getPaymentId(),
                PaymentEventType.PAYMENT_INITIATED,
                event.getReceiverId(),  // Sender is receiver of refund
                event.getSenderId(),     // Receiver is sender of refund
                event.getAmount(),
                0,
                LocalDateTime.now()
            ));
            
            if (success) {
                publish(event, PaymentEventType.REFUND_SUCCESS);
            } else {
                publish(event, PaymentEventType.REFUND_FAILED);
            }
        } catch (Exception ex) {
            publish(event, PaymentEventType.REFUND_FAILED);
        }
    }
    
    private void publish(PaymentEvent event, PaymentEventType type) {
        PaymentEvent response = new PaymentEvent(
            event.getPaymentId(),
            type,
            event.getSenderId(),
            event.getReceiverId(),
            event.getAmount(),
            0,
            LocalDateTime.now()
        );
        
        kafkaTemplate.send(KafkaTopic.PAYMENT_EVENTS, 
                          event.getPaymentId(), 
                          response);
    }
}
```

---

## Patch 5: Standardize DLQ/Retry Pattern (Credit Service Example)

### File: `credit-service/src/main/resources/application.properties` (Update)

```properties
# DLQ Configuration
spring.kafka.listener.ack-mode=manual
spring.kafka.listener.poll-timeout=3000
spring.kafka.consumer.enable-auto-commit=false
```

All DLQ/error handling is already implemented in `KafkaConfig.java` and `DLQConsumer.java` **(no changes needed)**—but ensure consistency across debit and credit services matches the existing pattern.

---

## Quick Implementation Order

1. **Day 1:** Apply Patch 1 (Debit Outbox) → test locally
2. **Day 2:** Apply same pattern to credit-service
3. **Day 3:** Apply Patch 2 (Observability) → all services
4. **Day 4:** Apply Patch 3 (Security) → environment setup
5. **Day 5:** Apply Patch 4 (Refund Consumer) → integrate
6. **Day 6:** Deploy to Docker Compose staging → test E2E

---

## Testing Each Patch

```bash
# Test Outbox + Publisher (debit-service)
mvn -pl debit-service test

# Test observability endpoint
curl http://localhost:8082/actuator/health
curl http://localhost:8082/actuator/prometheus | head -20

# Test API validation
curl -X POST http://localhost:8080/payments 
  -H "Content-Type: application/json" 
  -d '{"idempotencyKey":"", "senderId":"alice"}'  # Missing receiver → 400

# Test refund flow
curl -X POST http://localhost:8080/payments 
  -H "Content-Type: application/json" 
  -d '{"idempotencyKey":"test-1", "senderId":"alice", "recieverId":"bob"}'
```

---

**Next:** Deploy patches to staging K8s and run load/chaos tests.
