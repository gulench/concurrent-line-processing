package com.example.usage.spring.domain;

import java.util.List;

public record OrderResponse(List<OrderReplyLine> lines, boolean success, long durationMs) {}
