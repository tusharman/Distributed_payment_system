package com.tushar.debit_service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@EnableKafka
@SpringBootApplication
public class DebitServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(DebitServiceApplication.class, args);
	}

}
