package com.tushar.payment_service.controller;

import java.math.BigDecimal;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.tushar.payment_service.dto.PaymentRequest;
import com.tushar.payment_service.model.Payment;
import com.tushar.payment_service.repository.PaymentRepository;
import com.tushar.payment_service.service.PaymentService;

@RestController
@RequestMapping("/payments")
public class PaymentController {

    private final PaymentService service ;
   

    public PaymentController(PaymentService service) {
        this.service = service;
    }

    @PostMapping
    public Payment createPayment(@RequestParam BigDecimal amount, @RequestBody PaymentRequest request) {
    	Payment payment = service.createPayment(amount, request);
    	return payment;
    }
}