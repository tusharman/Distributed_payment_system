package com.tushar.debit_service.service;

import java.time.LocalDateTime;
import java.util.UUID;

import org.springframework.stereotype.Service;

import com.tushar.debit_service.model.Account;
import com.tushar.debit_service.model.DebitTransaction;
import com.tushar.debit_service.repository.AccountRepository;
import com.tushar.debit_service.repository.DebitRepository;

import dto.PaymentEvent;
import jakarta.transaction.Transactional;

@Service
public class DebitService {

	private final AccountRepository accountRepo;
	private final DebitRepository txnRepo;

	public DebitService(AccountRepository accountRepo, DebitRepository txnRepo) {
		this.accountRepo = accountRepo;
		this.txnRepo = txnRepo;
	}

	@Transactional
	public boolean processDebit(PaymentEvent event) {

		// ✅ 1. Idempotency check
		if (txnRepo.findByPaymentId(event.getPaymentId()).isPresent()) {
			return true; // already processed
		}
	
		// ✅ 2. Fetch account
		Account account = accountRepo.findById(event.getSenderId())
				.orElseThrow(() -> new RuntimeException("Account not found"));
		
		System.out.println("In Process debit ccount get suucessfully");
		// ✅ 3. Balance check
		if (account.getBalance().compareTo(event.getAmount()) < 0) {
			
			saveTransaction(event, "FAILED");
			System.out.println("In Process debit check balance");
			return false;
		}

		// ✅ 4. Deduct balance
		account.setBalance(account.getBalance().subtract(event.getAmount()));
		accountRepo.save(account);

		// ✅ 5. Save transaction (idempotency record)
		saveTransaction(event, "SUCCESS");
		System.out.println("In Process debit trax saved");
		return true;
	}

	private void saveTransaction(PaymentEvent event, String status) {

		DebitTransaction txn = new DebitTransaction();
		txn.setId(UUID.randomUUID().toString());
		txn.setPaymentId(event.getPaymentId());
		txn.setUserId(event.getSenderId());
		txn.setAmount(event.getAmount());
		txn.setStatus(status);
		txn.setCreatedAt(LocalDateTime.now());

		txnRepo.save(txn);
	}
}