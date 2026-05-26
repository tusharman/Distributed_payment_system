package com.tushar.debit_service.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.tushar.debit_service.model.DebitTransaction;

public interface DebitRepository extends JpaRepository<DebitTransaction, String> {
	
	 Optional<DebitTransaction> findByPaymentId(String paymentId);
}
