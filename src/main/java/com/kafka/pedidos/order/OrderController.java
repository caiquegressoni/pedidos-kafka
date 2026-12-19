package com.kafka.pedidos.order;

import com.kafka.pedidos.order.dto.CreateOrderRequest;
import com.kafka.pedidos.order.dto.OrderResponse;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/orders")
public class OrderController {
    private final OrderService orderService;
    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public OrderResponse create(@Valid @RequestBody CreateOrderRequest request){
        Order order = orderService.create(request);
        return OrderResponse.from(order);
    }

    @GetMapping
    public List<OrderResponse> findAll(){
        return orderService.findAll()
                .stream()
                .map(OrderResponse::from)
                .toList();
    }

    @GetMapping("/{id}")
    public OrderResponse findById(@PathVariable Long id){
        Order order = orderService.findById(id);
        return  OrderResponse.from(order);
    }
}
