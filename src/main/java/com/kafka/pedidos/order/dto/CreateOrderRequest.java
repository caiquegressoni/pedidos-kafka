package com.kafka.pedidos.order.dto;


import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotBlank(message = "o nome do cliente é obrigatório")
        String customerName,
        @NotNull(message = "o valor do pedido é obrigatório")
        @DecimalMin(value = "0.01", message = "o valor deve ser maior que zero")
        BigDecimal totalAmount
) {
}
