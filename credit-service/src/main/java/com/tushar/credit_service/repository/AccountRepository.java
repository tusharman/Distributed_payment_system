package com.tushar.credit_service.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.tushar.credit_service.model.Account;

public interface AccountRepository extends JpaRepository<Account, String> {
	
	Optional<Account> findByUserId(String userId);	


}
