package com.example.usage.spring.controller;

import org.springframework.web.bind.annotation.RestController;

import com.example.usage.spring.domain.OrderRequest;
import com.example.usage.spring.domain.OrderResponse;
import com.example.usage.spring.service.OrderProcessingService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;


/**
 * REST controller exposing the processing endpoint.
 */
@RestController
class OrderController {
    
    private final OrderProcessingService service;
    
    public OrderController(OrderProcessingService service) {
        this.service = service;
    }
    
    @PostMapping("/api/orders/process")
    public OrderResponse processOrder(@RequestBody OrderRequest request) {
        return service.processOrder(request);
    }
}
