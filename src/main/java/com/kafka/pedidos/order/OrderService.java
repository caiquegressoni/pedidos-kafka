package com.kafka.pedidos.order;

import com.kafka.pedidos.messaging.OrderEventPublish;
import com.kafka.pedidos.order.dto.CreateOrderRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class OrderService {
    private final OrderRepository orderRepository;
    private final OrderEventPublish publisher;

    public OrderService(OrderRepository orderRepository,
                        OrderEventPublish publisher) {
        this.orderRepository = orderRepository;
        this.publisher = publisher;
    }

    @Transactional
    public Order create(CreateOrderRequest request){
        var order = new Order(
                request.customerName(),
                request.totalAmount()
        );
        var savedOrder = orderRepository.save(order);
        publisher.publishOrderCreated(savedOrder);
        return savedOrder;
    }

    @Transactional(readOnly = true)
    public List<Order> findAll(){
        return orderRepository.findAll();
    }

    @Transactional(readOnly = true)
    public Order findById(Long id){
        return orderRepository.findById(id).orElseThrow(() -> new OrderNotFoundException(id));
    }
}
