package com.tushar.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.tushar.model.FailedNotification;

@Repository
public interface FailedNotificationRepository
        extends JpaRepository<FailedNotification, String> {
}