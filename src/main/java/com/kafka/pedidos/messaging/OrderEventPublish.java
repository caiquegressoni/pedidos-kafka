package com.kafka.pedidos.messaging;

import com.kafka.pedidos.order.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class OrderEventPublish {
    private static final String TOPIC = "orders.created";

    private final KafkaTemplate<String, OrderCreateEvent> kafkaTemplate;

    public OrderEventPublish(KafkaTemplate<String, OrderCreateEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishOrderCreated(Order order){
        var event = new OrderCreateEvent(
                order.getId(),
                order.getCustomerName(),
                order.getTotalAmount()
        );
        kafkaTemplate.send(
                TOPIC,
                String.valueOf(order.getId()),
                event
        );
    }
}
