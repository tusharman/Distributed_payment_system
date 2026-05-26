package com.tushar.payment_service.outbox;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.tushar.payment_service.repository.OutboxRepository;

@Service
public class OutboxCleanupService {

    private final OutboxRepository outboxRepository;

    public OutboxCleanupService(OutboxRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    @Scheduled(fixedDelay = 60000) // every 1 minute
    public void cleanup() {
        outboxRepository.deleteSentEvents();
        System.out.println("🧹 Cleaned up SENT events");
    }
}
