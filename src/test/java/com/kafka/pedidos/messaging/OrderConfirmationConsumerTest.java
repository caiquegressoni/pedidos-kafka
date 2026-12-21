package com.kafka.pedidos.messaging;

import com.kafka.pedidos.order.Order;
import com.kafka.pedidos.order.OrderNotFoundException;
import com.kafka.pedidos.order.OrderRepository;
import com.kafka.pedidos.order.OrderStatus;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

public class OrderConfirmationConsumerTest {
    @Test
    void onOrderCreatedShouldConfirmAndSaveOrder(){
        var repository = mock(OrderRepository.class);
        var consumer = new OrderConfirmationConsumer(repository);

        var order = new Order(
                "Ana",
                new BigDecimal("199.90")
        );
        var event = new OrderCreateEvent(
                1L,
                "Ana",
                new BigDecimal("199.90")
        );
        when(repository.findById(1L))
                .thenReturn(Optional.of(order));

        consumer.onOrderCreated(event);

        assertEquals(OrderStatus.CONFIRMED, order.getOrderStatus());
        verify(repository).save(order);
    }

    @Test
    void onOrderCreatedShouldNotSaveWhenOrderDoesNotExist(){
        var repository = mock(OrderRepository.class);
        var consumer = new OrderConfirmationConsumer(repository);

        var event = new OrderCreateEvent(
                99L,
                "Ana",
                new BigDecimal("199.90")
        );

        when(repository.findById(99L))
                .thenReturn(Optional.empty());

        assertThrows(OrderNotFoundException.class, () -> consumer.onOrderCreated(event));

        verify(repository, never()).save(any(Order.class));
    }
}
