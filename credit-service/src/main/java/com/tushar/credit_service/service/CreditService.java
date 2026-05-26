package com.tushar.credit_service.service;

import java.time.LocalDateTime;
import java.util.UUID;

import org.springframework.stereotype.Service;

import com.tushar.credit_service.model.Account;
import com.tushar.credit_service.model.CreditTransaction;
import com.tushar.credit_service.repository.AccountRepository;
import com.tushar.credit_service.repository.CreditTransactionRepository;

import dto.PaymentEvent;
import jakarta.transaction.Transactional;
@Service
public class CreditService {

    private final AccountRepository accountRepo;
    private final CreditTransactionRepository txnRepo;

    public CreditService(AccountRepository accountRepo,
                         CreditTransactionRepository txnRepo) {
        this.accountRepo = accountRepo;
        this.txnRepo = txnRepo;
    }

    @Transactional
    public boolean processCredit(PaymentEvent event) {

        // ✅ 1. Idempotency check
        if (txnRepo.findByPaymentId(event.getPaymentId()).isPresent()) {
            return true; // already processed
        }

        // ✅ 2. Fetch receiver account
        Account account = accountRepo.findByUserId(event.getReceiverId())
                .orElseThrow(() -> new RuntimeException("Receiver not found"));

        // ✅ 3. Add balance
        account.setBalance(account.getBalance().add(event.getAmount()));
        accountRepo.save(account);

        // ✅ 4. Save transaction
        saveTransaction(event, "SUCCESS");

        return true;
    }

    private void saveTransaction(PaymentEvent event, String status) {

        CreditTransaction txn = new CreditTransaction();
        txn.setId(UUID.randomUUID().toString());
        txn.setPaymentId(event.getPaymentId());
        txn.setUserId(event.getReceiverId());
        txn.setAmount(event.getAmount());
        txn.setStatus(status);
        txn.setCreatedAt(LocalDateTime.now());

        txnRepo.save(txn);
    }
}