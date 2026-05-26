package com.tushar.credit_service.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.tushar.credit_service.model.CreditTransaction;

public interface CreditTransactionRepository extends JpaRepository<CreditTransaction, String> {
	Optional<CreditTransaction> findByPaymentId(String paymentId);
}
