package com.example.usage.spring.domain;

import java.util.List;

public record OrderRequest(List<OrderLine> lines) {
    public List<OrderLine> getLines() { return lines; }
}
