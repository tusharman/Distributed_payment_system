package com.tushar.kafka_topic_manager.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    // 🔹 PAYMENT EVENTS
    @Bean
    public NewTopic paymentEvents() {
        return TopicBuilder.name("payment-events")
                .partitions(3)
                .replicas(1)
                .build();
    }
    
//    @Bean
//    public NewTopic paymentEventSuccess() {
//        return TopicBuilder.name("payment-success")
//                .partitions(3)
//                .replicas(1)
//                .build();
//    }
//    
//    @Bean
//    public NewTopic paymentEventFailed() {
//        return TopicBuilder.name("payment-failed")
//                .partitions(3)
//                .replicas(1)
//                .build();
//    }

    // 🔹 DEBIT EVENTS
    @Bean
    public NewTopic debitEvents() {
        return TopicBuilder.name("debit-topic")
                .partitions(3)
                .replicas(1)
                .build();
    }
    
    // 🔹 DEBIT EVENTS
//    @Bean
//    public NewTopic debitEventFailed() {
//        return TopicBuilder.name("debit-failed")
//                .partitions(3)
//                .replicas(1)
//                .build();
//    }
//    
//    // 🔹 DEBIT EVENTS
//    @Bean
//    public NewTopic debitEventSuccess() {
//        return TopicBuilder.name("debit-success")
//                .partitions(3)
//                .replicas(1)
//                .build();
//    }

    // 🔹 CREDIT EVENTS
    @Bean
    public NewTopic creditEvent() {
        return TopicBuilder.name("credit-topic")
                .partitions(3)
                .replicas(1)
                .build();
    }
    
    @Bean
    public NewTopic refundTopic() {
    	return TopicBuilder.name("refund-topic")
    			.partitions(3)
    			.replicas(1)
    			.build();
    }
    
//    @Bean
//    public NewTopic creditEventSuccess() {
//        return TopicBuilder.name("credit-success")
//                .partitions(3)
//                .replicas(1)
//                .build();
//    }
//    
//    @Bean
//    public NewTopic creditEventFailed() {
//        return TopicBuilder.name("credit-failed")
//                .partitions(3)
//                .replicas(1)
//                .build();
//    }

    // 🔥 DLQ TOPICS

    @Bean
    public NewTopic paymentDLT() {
        return TopicBuilder.name("payment-events-dlt")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic debitDLT() {
        return TopicBuilder.name("debit-events-dlt")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic creditDLT() {
        return TopicBuilder.name("credit-events-dlt")
                .partitions(3)
                .replicas(1)
                .build();
    }
}