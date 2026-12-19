package com.kafka.pedidos.messaging;

import com.kafka.pedidos.order.OrderRepository;
import com.kafka.pedidos.order.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConfirmationConsumer {
    private static final Logger log = LoggerFactory.getLogger(OrderConfirmationConsumer.class);

    private final OrderRepository orderRepository;

    public OrderConfirmationConsumer(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @KafkaListener(
            topics = "orders.created",
            groupId = "pedidos-confirmacao"
    )
    public void onOrderCreated(OrderCreateEvent orderCreateEvent) {
        orderRepository.findById(orderCreateEvent.orderId()).ifPresent(order -> {
            order.setOrderStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);

            log.info(
                    "Pedido {} confirmado {}",
                    order.getId(),
                    order.getCustomerName()
                    );
        });
    }
}
