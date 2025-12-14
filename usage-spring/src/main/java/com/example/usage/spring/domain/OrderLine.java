package com.example.usage.spring.domain;


public record OrderLine(String lineId, String customerId, String product, int quantity) {
    public String getLineId() { return lineId; }
    public String getCustomerId() { return customerId; }
}
