package com.tushar.payment_service.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.tushar.payment_service.model.Payment;

import dto.PaymentState;
import jakarta.transaction.Transactional;

@Repository
public interface PaymentRepository extends JpaRepository<Payment, String> {

	
	@Modifying(clearAutomatically = true, flushAutomatically = true)
	@Transactional
	@Query("UPDATE Payment p SET p.state = :newState, p.updatedAt = CURRENT_TIMESTAMP " +
	       "WHERE p.id = :id AND p.state = :currentState")
	int updateState(
	    @Param("id") String id,
	    @Param("currentState") PaymentState currentState,
	    @Param("newState") PaymentState newState
	);

	boolean existsByIdempotencyKey(String idempotencyKey);
}
