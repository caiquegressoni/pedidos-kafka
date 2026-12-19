# Pedidos com Kafka

API REST em Java e Spring Boot que cria pedidos no PostgreSQL e confirma o pedido de forma assíncrona por meio de um evento Kafka.

## Fluxo

1. O cliente envia `POST /api/orders`.
2. O service salva o pedido com `orderStatus = CREATED`.
3. O publisher envia um evento para o tópico `orders.created`, usando o ID do pedido como chave.
4. O consumer recebe o evento, busca o pedido e salva o status `CONFIRMED`.
5. O cliente consulta o pedido por ID.

A confirmação acontece de forma assíncrona. A resposta do POST pode mostrar `CREATED` enquanto o consumer processa o evento.

## Tecnologias

- Java 21 e Maven Wrapper
- Spring Boot, Spring Web MVC, Spring Data JPA e Validation
- Spring Kafka e Apache Kafka
- PostgreSQL
- Docker Compose
- JUnit e Mockito

## Pré-requisitos

- JDK 21
- Docker Desktop ou Docker Engine com Docker Compose

## Executar localmente

Na raiz do projeto, inicie os containers.

```bash
docker compose up -d
docker compose ps
```

Em seguida, inicie a aplicação no Windows.

```powershell
.\mvnw.cmd spring-boot:run
```

No Linux ou macOS, use `./mvnw spring-boot:run`. A API fica disponível em `http://localhost:8080`. O Compose fornece PostgreSQL na porta 5432 e Kafka na porta 9092.

## Endpoints

| Método | Caminho | Finalidade |
| --- | --- | --- |
| POST | `/api/orders` | Criar um pedido |
| GET | `/api/orders` | Listar pedidos |
| GET | `/api/orders/{id}` | Consultar um pedido |

### Criar e consultar no PowerShell

```powershell
$pedido = @{
    customerName = "Ana"
    totalAmount = 199.90
} | ConvertTo-Json

$resposta = Invoke-RestMethod -Method Post `
    -Uri "http://localhost:8080/api/orders" `
    -ContentType "application/json" `
    -Body $pedido

$resposta
Invoke-RestMethod -Uri "http://localhost:8080/api/orders/$($resposta.id)"
```

O POST retorna HTTP 201 e o ID gerado. Consulte novamente após alguns instantes para observar `orderStatus = CONFIRMED`.

## Testes

Os testes unitários do service e do consumer usam Mockito para simular dependências. O teste de inicialização do Spring pode precisar dos serviços locais ativos.

```powershell
.\mvnw.cmd test
```

## Encerrar

Pare a aplicação com Ctrl+C. Para parar os containers do Compose, execute

```bash
docker compose down
```

## Organização do código

- `order` contém a entidade, o repositório, o service e o controller.
- `order.dto` contém os dados de entrada e saída da API.
- `messaging` contém o evento, o publisher e o consumer.

## Conceitos estudados

O tópico organiza os eventos publicados. A chave permite encaminhar eventos do mesmo pedido à mesma partição enquanto a distribuição permanecer estável. O grupo de consumidores acompanha as posições de leitura por partição. O envio ao Kafka é assíncrono e pode falhar independentemente da gravação no banco.

O guia original de estudos foi preservado em [docs/guia-de-estudos.md](docs/guia-de-estudos.md).
