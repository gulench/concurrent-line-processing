package com.example.usage.spring.service;

import org.springframework.stereotype.Service;

import com.example.concurrent.api.ConcurrentProcessor;
import com.example.concurrent.api.ProcessingResult;
import com.example.usage.spring.domain.OrderLine;
import com.example.usage.spring.domain.OrderReplyLine;
import com.example.usage.spring.domain.OrderRequest;
import com.example.usage.spring.domain.OrderResponse;

/**
 * Service that uses the processor bean.
 */
@Service
public class OrderProcessingService {
    
    private final ConcurrentProcessor<OrderRequest, OrderLine, OrderReplyLine> processor;
    
    public OrderProcessingService(
            ConcurrentProcessor<OrderRequest, OrderLine, OrderReplyLine> processor) {
        this.processor = processor;
    }
    
    public OrderResponse processOrder(OrderRequest request) {
        ProcessingResult<OrderReplyLine> result = processor.process(request);
        
        return new OrderResponse(
                result.getReplyLines(),
                result.isCompletedSuccessfully(),
                result.getMetrics().getTotalDuration().toMillis());
    }
}
