package com.tushar.debit_service.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.tushar.debit_service.model.FailedTransaction;

@Repository
public interface FailedTransactionRespositoty extends JpaRepository<FailedTransaction, String> {

}
