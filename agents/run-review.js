#!/usr/bin/env node
// Lightweight repo review runner for the Technical Architect agent
// Usage: node agents/run-review.js

const { execSync } = require('child_process');
const fs = require('fs');

function run(cmd){
  try{ return execSync(cmd, { encoding: 'utf8', stdio: 'pipe' }); }
  catch(e){ return e.stdout || e.message; }
}

const report = [];
report.push('# Repo Review Report\n');
report.push('Generated: ' + new Date().toISOString() + '\n');

// 1) List top-level services
report.push('## Services\n');
const services = run("ls -1 | egrep 'payment-service|debit-service|credit-service|transaction-service|kafka-topic-manager|notification-service' || true");
report.push(services + '\n');

// 2) Check for common-dto
report.push('## Shared DTOs\n');
if (fs.existsSync('common-dto')) {
  report.push('Found common-dto. Listing DTO files:\n');
  report.push(run("ls -1 common-dto/src/main/java/dto || true") + '\n');
} else {
  report.push('No common-dto folder found.\n');
}

// 3) Search for Kafka topics and listeners
report.push('## Kafka Topics & Listeners\n');
report.push(run("grep -R --line-number \"KafkaTopic\|@KafkaListener\|\.send(\" -n --include=\"*.java\" || true") + '\n');

// 4) Check outbox usage
report.push('## Outbox Pattern\n');
report.push(run("grep -R --line-number \"Outbox\|OutboxEvent\" --include=\"*.java\" || true") + '\n');

// 5) Check for idempotency
report.push('## Idempotency checks\n');
report.push(run("grep -R --line-number \"idempotency\|existsByIdempotencyKey\|findByPaymentId\" --include=\"*.java\" || true") + '\n');

// 6) Check for @Version usage
report.push('## JPA Version (optimistic locking)\n');
report.push(run("grep -R --line-number \"@Version\" --include=\"*.java\" || true") + '\n');

// 7) DLQ and ErrorHandler
report.push('## DLQ / Error Handler\n');
report.push(run("grep -R --line-number \"DLQ\|dlt\|DeadLetterPublishingRecoverer\|DefaultErrorHandler\" --include=\"*.java\" || true") + '\n');

// 8) Topics created by kafka-topic-manager
report.push('## Topic Manager\n');
report.push(run("grep -R --line-number \"TopicBuilder\|newTopic\" --include=\"*.java\" kafka-topic-manager || true") + '\n');

// 9) Summarize candidate risks (very simple heuristics)
report.push('## Quick Risk Heuristics\n');
const outboxFound = run("grep -R --line-number \"OutboxEvent\" --include=\"*.java\" || true");
if (!outboxFound || outboxFound.trim() === '') report.push('- Outbox pattern missing in many services (risk: lost events on local commit then network failure)\n');
else report.push('- Outbox pattern present in payment-service (good)\n');

const idempotencyFound = run("grep -R --line-number \"existsByIdempotencyKey\|findByPaymentId\" --include=\"*.java\" || true");
if (!idempotencyFound || idempotencyFound.trim() === '') report.push('- Idempotency checks missing in some services (risk: duplicate processing)\n');
else report.push('- Idempotency checks present in participant services (good)\n');

report.push('\n---\n');

const out = report.join('\n');
fs.writeFileSync('agents/repo-review.md', out);
console.log('Report written to agents/repo-review.md');
