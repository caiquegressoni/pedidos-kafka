package com.kafka.pedidos.order;

import com.kafka.pedidos.messaging.OrderEventPublish;
import com.kafka.pedidos.order.dto.CreateOrderRequest;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class OrderServiceTest {
    @Test
    void createShouldSaveOrderAndPublishEvent(){
        //Arrange: preparar as dependências simuladas
        var repository = mock(OrderRepository.class);
        var publisher = mock(OrderEventPublish.class);
        var service = new OrderService(repository, publisher);

        var request = new CreateOrderRequest(
                "Ana",
                new BigDecimal("199.90")
        );

        //Simula o save: Espera devolver o mesmo pedido que o service enviar
        when(repository.save(any(Order.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        //Act: executa o comportamento que queremos testar
        var result = service.create(request);

        //Assert: verifica o resultado
        assertEquals("Ana", result.getCustomerName());
        assertEquals(new BigDecimal("199.90"), result.getTotalAmount());
        assertEquals(OrderStatus.CREATED, result.getOrderStatus());

        //Verificar que o service usou as dependências
        verify(repository).save(any(Order.class));
        verify(publisher).publishOrderCreated(result);
    }
}
