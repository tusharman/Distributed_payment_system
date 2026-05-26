# Payment System Architecture & Flowcharts (ASCII Diagrams)

## System Architecture Diagram (Layered)

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                           PRESENTATION LAYER                                     │
│                    (Frontend / Mobile / Third-party APIs)                         │
└─────────────────────────────────────┬──────────────────────────────────────────────┘
                                      │ HTTP/REST
                    ┌─────────────────┴─────────────────┐
                    ↓                                   ↓
        ┌─────────────────────────┐      ┌──────────────────────────┐
        │   API Gateway / LB      │      │  Payment-Service Port    │
        │  (Nginx / AWS ALB)      │      │       :8080              │
        └─────────────────────────┘      └──────────────────────────┘
                                                      │
┌──────────────────────────────────────────────────────┼──────────────────────────────────┐
│                         SERVICE LAYER                                                   │
│                                                      ↓                                   │
│   ┌──────────────────────────────────────────────────────────────────────────────────┐  │
│   │                        ORCHESTRATION LAYER                                       │  │
│   │                                                                                  │  │
│   │  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────────────────┐ │  │
│   │  │ Payment Service │    │   Outbox TB     │    │   Payment State Machine     │ │  │
│   │  │   (Orchestr.)   │───→│  (outbox_event) │    │   OrchestratorService       │ │  │
│   │  │                 │    │                 │    │   INITIATED→DEBIT_INITIATED │ │  │
│   │  │ • PaymentCtrl   │    │ Status: NEW     │    │   DEBIT_INITIATED→CREDIT... │ │  │
│   │  │ • OutboxPub     │    │ Retry logic     │    │   CREDIT_SUCCESS→COMPLETED  │ │  │
│   │  │                 │    │                 │    │                             │ │  │
│   │  └────────┬────────┘    └────────┬────────┘    └────────┬────────────────────┘ │  │
│   │           │                      │                      │                      │  │
│   └───────────┼──────────────────────┼──────────────────────┼──────────────────────┘  │
│               │                      │                      │                         │
├───────────────┼──────────────────────┼──────────────────────┼─────────────────────────┤
│   KAFKA LAYER │                      │                      │                         │
│               ↓                      ↓                      ↓                         │
│  ┌─────────────────────┐  ┌──────────────────────────────────────────────────────┐  │
│  │  Kafka Topics       │  │  Message Flow (all keyed by paymentId)               │  │
│  │                     │  │                                                      │  │
│  │ • payment-events    │  │ PAYMENT_INITIATED ──→ [orchestrator] ──→ debit-topic │  │
│  │ • debit-topic       │  │ DEBIT_SUCCESS ──→ [orchestrator] ──→ credit-topic   │  │
│  │ • credit-topic      │  │ CREDIT_SUCCESS ──→ [orchestrator] ──→ payment DB    │  │
│  │ • refund-topic      │  │                         UPDATE: COMPLETED           │  │
│  │ • *-dlq (3x)        │  │                                                      │  │
│  │                     │  │ ON FAILURE: [orchestrator] ──→ refund-topic         │  │
│  │ Replication: 3      │  │ Partitions: 3 (paymentId % 3)                       │  │
│  │ Brokers: 3          │  │                                                      │  │
│  └─────────────────────┘  └──────────────────────────────────────────────────────┘  │
│                                                                                      │
├──────────────────────────────────────────────────────────────────────────────────────┤
│   PARTICIPANT MICROSERVICES LAYER                                                    │
│                                                                                      │
│  ┌──────────────┐       ┌──────────────┐       ┌──────────────┐   ┌──────────────┐ │
│  │ Debit-Srv    │       │ Credit-Srv   │       │ Transaction  │   │ Refund-Srv   │ │
│  │ Port :8082   │       │ Port :8084   │       │ Port :8081   │   │ (NEW)        │ │
│  │              │       │              │       │              │   │              │ │
│  │ Consumer     │       │ Consumer     │       │ Consumer     │   │ Consumer     │ │
│  │ → debit-topic│       │ → credit-tp  │       │ → payment-ev │   │ → refund-tp  │ │
│  │              │       │              │       │              │   │              │ │
│  │ Producer     │       │ Producer     │       │ Producer     │   │ Producer     │ │
│  │ → payment-ev │       │ → payment-ev │       │ → payment-ev │   │ → payment-ev │ │
│  │              │       │              │       │              │   │              │ │
│  │ Idempotency  │       │ Idempotency  │       │ Idempotency  │   │ Idempotency  │ │
│  │ √ Implemented│       │ √ Implemented│       │ √ Implemented│   │ √ To add     │ │
│  │              │       │              │       │              │   │              │ │
│  │ DLQ Handler  │       │ DLQ Handler  │       │ DLQ Handler  │   │ DLQ Handler  │ │
│  │ √ Active     │       │ √ Active     │       │ Partial      │   │ To add       │ │
│  └──────┬───────┘       └──────┬───────┘       └──────┬───────┘   └──────┬───────┘ │
│         │                      │                      │                  │         │
└─────────┼──────────────────────┼──────────────────────┼──────────────────┼─────────┘
          │                      │                      │                  │
┌─────────┼──────────────────────┼──────────────────────┼──────────────────┼─────────┐
│ PERSIST │                      │                      │                  │         │
│ LAYER   ↓                      ↓                      ↓                  ↓         │
│  ┌────────────────┐    ┌────────────────┐    ┌────────────────┐   ┌────────────────┐
│  │ MySQL Debit-DB │    │ MySQL Credit-DB│    │ MySQL Trans-DB │   │ MySQL Refund-DB│
│  │                │    │                │    │                │   │                │
│  │ • accounts     │    │ • accounts     │    │ • transactions │   │ (share credit) │
│  │ • debit_tx     │    │ • credit_tx    │    │ • status       │   │                │
│  │ • failed_tx    │    │ • failed_tx    │    │ • failed_tx    │   │                │
│  │                │    │                │    │                │   │                │
│  │ Backup: Daily  │    │ Backup: Daily  │    │ Backup: Daily  │   │ Backup: Daily  │
│  └────────────────┘    └────────────────┘    └────────────────┘   └────────────────┘
│
└─────────────────────────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────────────────────┐
│ SUPPORTING SERVICES / INFRASTRUCTURE                                                 │
│                                                                                      │
│  ┌─────────────┐  ┌──────────────────┐  ┌────────────────┐  ┌──────────────────┐    │
│  │ Kafka-Topic │  │ Prometheus +     │  │ Zipkin (Tracing│  │ ELK / CloudWatch │    │
│  │ Manager     │  │ Grafana (Metrics)│  │ + Correlation) │  │ (Logging)        │    │
│  │             │  │                  │  │   (Jaeger)     │  │                  │    │
│  │ • Init      │  │ • Throughput     │  │ • Trace        │  │ • JSON Logs      │    │
│  │ • Topic cfg │  │ • Latency (p99)  │  │ • Latency      │  │ • Correlation ID │    │
│  │ • Cleanup   │  │ • Error rate     │  │ • Dependencies │  │ • Error stack    │    │
│  └─────────────┘  └──────────────────┘  └────────────────┘  └──────────────────┘    │
│                                                                                      │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

---

## Saga Payment Flow Diagram (Detailed)

```
INIT: Client POST /payments
│
├─ (1) VALIDATION
│   ├─→ Check amount > 0
│   ├─→ Check senderId/receiverId not null
│   ├─→ Check idempotency key (unique DB key)
│   └─→ ✅ OK | ❌ 400 Bad Request + log
│
├─ (2) CREATE PAYMENT
│   ├─→ Generate paymentId (UUID)
│   ├─→ DB Transaction START
│   ├─→   INSERT Payment (state=INITIATED)
│   ├─→   INSERT OutboxEvent (status=NEW, payload=PAYMENT_INITIATED)
│   ├─→ DB Transaction COMMIT
│   └─→ Return Payment{id, state} to client
│
├─ (3) OUTBOX PUBLISHER (scheduled, 20s interval)
│   ├─→ SELECT * FROM outbox_event WHERE status IN ('NEW', 'RETRYING')
│   ├─→ FOR EACH event:
│   │   ├─→ Parse payload → PaymentEvent
│   │   ├─→ Kafka SEND(topic=payment-events, key=paymentId, value=event)
│   │   ├─→ DB UPDATE outbox_event SET status='SENT', retryCount=0
│   │   ├─→ ON ERROR:
│   │   │   ├─→ retryCount++
│   │   │   ├─→ IF retryCount >= 3:
│   │   │   │   ├─→ DB UPDATE status='FAILED'
│   │   │   │   └─→ SEND to payment-events-dlt
│   │   │   └─→ ELSE:
│   │   │       └─→ DB UPDATE status='RETRYING', nextRetryAt=now+exp_backoff
│   │
├─ (4) ORCHESTRATOR RECEIVES EVENT (msg key=paymentId)
│   ├─→ Consumer: PaymentEventConsumer.consume(message)
│   ├─→ Parse JSON → PaymentEvent{paymentId, eventType=PAYMENT_INITIATED, ...}
│   ├─→ Call: OrchestratorService.handleEvent(event)
│   │
│   ├─→ handlePaymentInitiated(event):
│   │   ├─→ DB: UPDATE Payment SET state='DEBIT_INITIATED' WHERE id=paymentId AND state='INITIATED'
│   │   ├─→ IF 0 rows affected → return (concurrent update or already advanced, idempotent)
│   │   ├─→ Kafka SEND(topic='debit-topic', key=paymentId, value=event)
│   │
│   ├─ (5.1) DEBIT SERVICE CONSUMES
│   │   ├─→ DebitEventConsumer.consume(event) 
│   │   ├─→ IDEMPOTENCY: SELECT FROM debit_transaction WHERE paymentId=X
│   │   ├─→ IF exists → return true (already processed)
│   │   ├─→ ELSE:
│   │   │   ├─→ DB Transaction START
│   │   │   ├─→   SELECT Account WHERE userId=senderId FOR UPDATE (lock)
│   │   │   ├─→   CHECK balance >= amount
│   │   │   ├─→   IF insufficient:
│   │   │   │   ├─→   INSERT debit_transaction(status='FAILED')
│   │   │   │   └─→   SEND DEBIT_FAILED to payment-events [direct kafka]
│   │   │   ├─→   ELSE:
│   │   │   │   ├─→   UPDATE Account SET balance = balance - amount (version++)
│   │   │   │   ├─→   INSERT debit_transaction(status='SUCCESS')
│   │   │   │   ├─→   SEND DEBIT_SUCCESS to payment-events
│   │   │   ├─→ DB Transaction COMMIT
│   │   │   ├─→ ON OptimisticLockException: retry logic (DefaultErrorHandler)
│   │   │
│   │   ├─ ON ERROR / DefaultErrorHandler:
│   │   │   ├─→ Retry up to 3 times (3s apart)
│   │   │   ├─→ IF still fails: DeadLetterPublishingRecoverer
│   │   │   │   ├─→ SEND to debit-dlq
│   │   │   │   ├─→ DLQConsumer.consume() triggered
│   │   │   │   ├─→ classifyFailure(exceptionClass):
│   │   │   │   │   ├─→ IF TimeoutException/ConnectException → TRANSIENT
│   │   │   │   │   └─→ ELSE → PERMANENT
│   │   │   │   ├─→ saveFailedTxn(event, failureType)
│   │   │   │   ├─→ IF TRANSIENT: retry(event, originalTopic)
│   │   │   │   └─→ IF PERMANENT: handlePermanentFailure() + manual review
│   │
│   ├─→ handleDebitSuccess(event):
│   │   ├─→ DB: UPDATE Payment SET state='CREDIT_INITIATED' WHERE id=paymentId AND state='DEBIT_INITIATED'
│   │   ├─→ Kafka SEND(topic='credit-topic', key=paymentId, value=event)
│   │
│   ├─→ handleDebitFailed(event):
│   │   └─→ DB: UPDATE Payment SET state='FAILED' WHERE id=paymentId
│   │
│   ├─ (5.2) CREDIT SERVICE CONSUMES
│   │   ├─→ CreditEventConsumer.consume(event)
│   │   ├─→ IDEMPOTENCY: SELECT FROM credit_transaction WHERE paymentId=X
│   │   ├─→ IF exists → return true
│   │   ├─→ ELSE:
│   │   │   ├─→ DB Transaction START
│   │   │   ├─→   SELECT Account WHERE userId=receiverId FOR UPDATE
│   │   │   ├─→   UPDATE Account SET balance = balance + amount (version++)
│   │   │   ├─→   INSERT credit_transaction(status='SUCCESS')
│   │   │   ├─→ DB Transaction COMMIT
│   │   │   ├─→ SEND CREDIT_SUCCESS to payment-events
│   │   │
│   ├─→ handleCreditSuccess(event):
│   │   ├─→ DB: UPDATE Payment SET state='COMPLETED' WHERE id=paymentId AND state='CREDIT_INITIATED'
│   │   ✅ PAYMENT COMPLETE
│   │
│   ├─→ handleCreditFailed(event):
│   │   ├─→ DB: UPDATE Payment SET state='REFUND_INITIATED' WHERE id=paymentId
│   │   ├─→ Kafka SEND(topic='refund-topic', key=paymentId, value=event)
│   │
│   ├─ (5.3) REFUND SERVICE CONSUMES (NEW)
│   │   ├─→ RefundEventConsumer.consume(event)
│   │   ├─→ DB Transaction START
│   │   ├─→   SELECT Account WHERE userId=senderId (to be refunded)
│   │   ├─→   UPDATE Account SET balance = balance + amount
│   │   ├─→ DB Transaction COMMIT
│   │   ├─→ SEND REFUND_SUCCESS to payment-events
│   │
│   ├─→ handleRefundSuccess(event):
│   │   └─→ DB: UPDATE Payment SET state='FAILED' WHERE id=paymentId
│   │
└─ (6) END STATES
    ├─→ ✅ COMPLETED (credit succeeded)
    ├─→ ❌ FAILED (debit failed OR credit failed then refund succeeded)
    ├─→ ⚠️  REFUND_FAILED (credit failed, refund also failed → manual review)
    └─→ 🔴 DLQ (any service error after max retries)
```

---

## Message Flow Timeline Example

```
TIME    |  PAYMENT-SVC            |  KAFKA TOPIC           |  DEBIT-SVC     |  CREDIT-SVC
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:00   | Client: POST /payments  |                        |                |
        | paymentId=abc123        |                        |                |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:01   | Create Payment DB row   |                        |                |
        | state=INITIATED         |                        |                |
        | Create Outbox-NEW       |                        |                |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:05   |                         |                        |                |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:20   | OutboxPublisher         |                        |                |
        | polls & sends:          |                        |                |
        | PAYMENT_INITIATED       | abc123:PAYMENT_        |                |
        |                         | INITIATED              |                |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:21   |                         |                        | Consume        |
        |                         |                        | Process debit  |
        |                         |                        | Check balance  |
        |                         |                        | ✅ SUCCESS     |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:22   |                         |                        |                | Send event
        | Consume DEBIT_SUCCESS   | abc123:DEBIT_SUCCESS   |                |
        | state: INITIATED→       |                        |                |
        | CREDIT_INITIATED        | abc123:CREDIT_         |                |
        |                         | INITIATED              |                |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:23   |                         |                        |                | Consume
        |                         |                        |                | Process credit
        |                         |                        |                | ✅ SUCCESS
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:24   |                         |                        |                | Send event
        | Consume CREDIT_SUCCESS  | abc123:CREDIT_SUCCESS  |                |
        | state: CREDIT_          |                        |                |
        | INITIATED→COMPLETED     |                        |                |
────────┼─────────────────────────┼────────────────────────┼────────────────┼──────────────
00:25   | PAYMENT COMPLETE ✅     | (Payment DB: state=    |                |
        |                         |  COMPLETED)            |                |
        |                         |                        |                |
────────┴─────────────────────────┴────────────────────────┴────────────────┴──────────────

KEY METRICS FOR LATENCY:
• 00:00 → 00:01: Submit validation (< 50ms)
• 00:01 → 00:20: Outbox poll + send to Kafka (20s SLA)
• 00:20 → 00:22: Debit processing (sub-second)
• 00:22 → 00:24: Credit processing (sub-second)
• 00:24 → 00:25: Orchestrator state update (< 50ms)

TOTAL P99 LATENCY: ~20-25 seconds (outbox polling dominant)
```

---

## High-Level Deployment Topology

```
┌─────────────────────────────────────────────────────────────────────┐
│  AWS Cloud / K8s Region (us-west-2)                                 │
│                                                                     │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │  EKS Cluster: payment-prod                                  │   │
│  │                                                             │   │
│  │  Availability Zones: us-west-2a, us-west-2b, us-west-2c   │   │
│  │                                                             │   │
│  │  ┌──────────────────────────────────────────────────────┐  │   │
│  │  │ Ingress (ALB)                                        │  │   │
│  │  │ api.payment-system.com → 443/80                      │  │   │
│  │  └──────────┬───────────────────────────────────────────┘  │   │
│  │             │                                              │   │
│  │  ┌──────────▼──────────────────────────────────────────┐  │   │
│  │  │ Service Mesh (optional: Istio/Linkerd)             │  │   │
│  │  │ • mTLS between services                             │  │   │
│  │  │ • Circuit breaker + retry                           │  │   │
│  │  │ • Rate limiting                                     │  │   │
│  │  └──────────┬───────────────────────────────────────────┘  │   │
│  │             │                                              │   │
│  │  ┌──────────┴───────────────────────────────────────────┐  │   │
│  │  │ Payment System Namespace (replicated 3x for HA)     │  │   │
│  │  │                                                     │  │   │
│  │  │ ┌─ AZ-a ────┐  ┌─ AZ-b ────┐  ┌─ AZ-c ────┐       │  │   │
│  │  │ │ Payment    │  │ Debit     │  │ Credit    │       │  │   │
│  │  │ │ Pod (:80)  │  │ Pod       │  │ Pod       │       │  │   │
│  │  │ │            │  │           │  │           │       │  │   │
│  │  │ │ Transc     │  │ TX-Svc    │  │ Kafka-TM  │       │  │   │
│  │  │ │ Pod        │  │ Pod       │  │ Job       │       │  │   │
│  │  │ └────────────┘  └───────────┘  └───────────┘       │  │   │
│  │  │                                                     │  │   │
│  │  └─────────────────────────────────────────────────────┘  │   │
│  │                                                             │   │
│  └─────────────────────────────────────────────────────────┘   │   │
│                                                                 │   │
│  ┌─────────────────────────────────────────────────────────┐   │   │
│  │  AWS MSK (Managed Kafka)                                │   │   │
│  │  • 3 brokers (multi-AZ)                                │   │   │
│  │  • SASL/SSL enabled                                    │   │   │
│  │  • Encryption at rest + in-transit                     │   │   │
│  │  • Auto-scaling enabled                                │   │   │
│  │  • CloudWatch metrics                                  │   │   │
│  │                                                         │   │   │
│  │  Topics (3 partitions, RF=3):                          │   │   │
│  │  - payment-events                                      │   │   │
│  │  - debit-topic / credit-topic / refund-topic           │   │   │
│  │  - *-dlq (3)                                           │   │   │
│  └─────────────────────────────────────────────────────────┘   │   │
│                                                                 │   │
│  ┌─────────────────────────────────────────────────────────┐   │   │
│  │  AWS RDS (Multi-AZ MySQL 8.0)                          │   │   │
│  │                                                         │   │   │
│  │  • 3 DBs (payment_db, debit_db, credit_db)            │   │   │
│  │  • Primary + Replica (failover < 1min)                 │   │   │
│  │  • Backup: daily + WAL archive (S3)                    │   │   │
│  │  • Read replicas for analytics (optional)              │   │   │
│  │  • Encryption + IAM auth                               │   │   │
│  └─────────────────────────────────────────────────────────┘   │   │
│                                                                 │   │
│  ┌─────────────────────────────────────────────────────────┐   │   │
│  │  Observability Stack (EKS add-ons)                      │   │   │
│  │                                                         │   │   │
│  │  • Prometheus + Grafana (metrics + dashboards)         │   │   │
│  │  • Jaeger (distributed tracing)                        │   │   │
│  │  • CloudWatch Logs Insights (centralized logging)      │   │   │
│  │  • AlertManager (on-call routing)                      │   │   │
│  │  • PagerDuty / Slack integration                       │   │   │
│  └─────────────────────────────────────────────────────────┘   │   │
│                                                                 │   │
└─────────────────────────────────────────────────────────────────┘   │
                                                                       │
   ┌────────────────────────────────────────────────────────────────┐ │
   │  CI/CD Pipeline (GitHub Actions → ArgoCD)                     │ │
   │  • Build & push images (ECR)                                  │ │
   │  • Run security scan (Trivy)                                  │ │
   │  • Deploy to staging (automatic)                              │ │
   │  • Run E2E tests (Postman / Cypress)                          │ │
   │  • Manual approval for production                             │ │
   │  • Canary release (5% → 25% → 100%)                           │ │
   │  • Rollback on error                                          │ │
   └────────────────────────────────────────────────────────────────┘ │
                                                                       │
   ┌────────────────────────────────────────────────────────────────┐ │
   │  Disaster Recovery (Weekly Tests)                             │ │
   │  • Cross-region replication (standby)                         │ │
   │  • RTO: 5 minutes, RPO: < 1 minute                            │ │
   │  • Chaos testing (SimianArmy, Gremlin)                        │ │
   │  • Incident runbooks in wiki                                  │ │
   └────────────────────────────────────────────────────────────────┘ │
                                                                       │
└───────────────────────────────────────────────────────────────────────┘
```

---

## Deployment Checklist (Before Go-Live)

- [ ] All services have Dockerfile + Helm charts
- [ ] Secrets externalized (no hardcoded credentials)
- [ ] Observability stack deployed (Prometheus + Grafana + Jaeger + Logs)
- [ ] Load testing: 1000 TPS for 10 minutes (P99 < 2s)
- [ ] Chaos testing: broker failure → recovery < 5 sec
- [ ] Database failover tested: RTO < 1 min
- [ ] Backup restore tested: full DB recovery in < 30 min
- [ ] DR plan documented and rehearsed
- [ ] On-call runbooks written
- [ ] Legal/compliance review done (PCI-DSS if needed)
- [ ] Security audit completed (SAST, DAST, SBOM)
- [ ] Performance baseline established
- [ ] Monitoring alerts configured (error rate, latency, resource usage)

---

**Document Version:** 1.0  
**Last Updated:** 2026-05-22  
**Audience:** Architects, DevOps, Backend Engineers
