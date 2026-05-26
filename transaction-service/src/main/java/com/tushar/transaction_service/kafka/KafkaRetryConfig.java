package com.tushar.transaction_service.kafka;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration
public class KafkaRetryConfig {

	 @Bean
	    public TaskScheduler taskScheduler() {
	        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
	        scheduler.setPoolSize(2); // number of threads
	        scheduler.setThreadNamePrefix("kafka-retry-");
	        scheduler.initialize();
	        return scheduler;
	    }
}