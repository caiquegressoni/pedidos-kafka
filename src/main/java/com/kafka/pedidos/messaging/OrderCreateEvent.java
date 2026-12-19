package com.kafka.pedidos.messaging;

import java.math.BigDecimal;

public record OrderCreateEvent(
        Long orderId,
        String customerName,
        BigDecimal totalAmount
) {
}
