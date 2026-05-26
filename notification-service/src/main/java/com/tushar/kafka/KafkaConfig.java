package com.tushar.kafka;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration
@EnableKafka
public class KafkaConfig {

	@Bean
	public DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafkaTemplate) {

		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
				(record, ex) -> new TopicPartition(record.topic() + "-dlq", record.partition()));

		ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);

		backOff.setInitialInterval(2000L);
		backOff.setMultiplier(2.0);
		backOff.setMaxInterval(10000L);

		return new DefaultErrorHandler(recoverer, backOff);
	}
}