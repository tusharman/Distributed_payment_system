package com.tushar.payment_service.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import com.tushar.payment_service.model.OutboxEvent;

import jakarta.transaction.Transactional;

public interface OutboxRepository extends JpaRepository<OutboxEvent, String> {

	@Transactional
	@Modifying
	@Query("DELETE FROM OutboxEvent o WHERE o.status = 'SENT'")
	void deleteSentEvents();

	@Query(value = """
			    SELECT * FROM outbox_event
				    WHERE status IN ('NEW', 'RETRYING')
			""", nativeQuery = true)
	List<OutboxEvent> findAndLockNewEvents();

}
