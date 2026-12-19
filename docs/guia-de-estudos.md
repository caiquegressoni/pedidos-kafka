# Pedidos-kafka

\# Projeto Pedidos com Kafka — documentação e passo a passo





\## 1. O que você será construir



Um sistema de pedidos em Java (Spring Boot) com mensageria:



1\. Um cliente cria um pedido via API REST (`POST /api/orders`).

2\. A API salva o pedido no PostgreSQL com status `CREATED` e \*\*publica um evento\*\* no tópico Kafka `orders.created`.

3\. Um \*\*consumidor\*\* escuta esse tópico, processa o evento e marca o pedido como `CONFIRMED` (simulando a etapa de confirmação/notificação que, num sistema real, seria outro serviço).



```

Cliente ──POST /api/orders──▶ API (Spring Boot) ──salva──▶ PostgreSQL

\\\&#x20;                                  │

\\\&#x20;                                  └──publica evento──▶ Kafka (tópico orders.created)

\\\&#x20;                                                             │

\\\&#x20;                                  Consumer ◀──escuta─────────┘

\\\&#x20;                                  │

\\\&#x20;                                  └──atualiza status para CONFIRMED──▶ PostgreSQL

```



\## 2. Stack e pré-requisitos



\- Java 21 (LTS) — ou Java 25, o LTS mais recente; o Spring Boot 4.2 aceita de 17 a 27

\- Docker e Docker Compose (para Kafka e PostgreSQL)

\- Spring Boot 4.2.0 (versão mais recente, de novembro/2026) com: Spring Web, Spring Data JPA, Spring for Apache Kafka, Validation, PostgreSQL Driver

\- Apache Kafka 4.4.0 (versão mais recente, de outubro/2026)

\- PostgreSQL 19 (versão mais recente, de novembro/2026)

\- Testes: JUnit 6 (mesmo modelo de programação do JUnit 5, pacotes `org.junit.jupiter`) + Mockito. No Spring Boot 4, o Initializr gera starters de teste por tecnologia (por exemplo `spring-boot-starter-webmvc-test` e `spring-boot-starter-data-jpa-test`), que trazem o JUnit e o Mockito — você não precisa adicionar dependência de teste na mão. Se aparecer um aviso do Mockito sobre "self-attaching a Java agent" ao rodar os testes no Java 21+, é só um aviso: os testes rodam normalmente; a configuração do agente no Surefire é um refinamento opcional para depois.



Criar o projeto no Spring Initializr com: Maven, Java 21, Spring Boot 4.2.0 e as dependências \*\*Spring Web, Spring Data JPA, Spring for Apache Kafka, Validation, PostgreSQL Driver\*\*. Nome: `pedidos-kafka`, pacote `com.pedidos`.





\## 3. Estrutura de pastas (alvo final)



```

pedidos-kafka/

├── docker-compose.yml

├── pom.xml

└── src/

\\\&#x20;   ├── main/

\\\&#x20;   │   ├── java/com/pedidos/

\\\&#x20;   │   │   ├── PedidosKafkaApplication.java   (nome gerado pelo Initializr — mantenha)

\\\&#x20;   │   │   ├── order/

\\\&#x20;   │   │   │   ├── Order.java              (entidade JPA)

\\\&#x20;   │   │   │   ├── OrderStatus.java        (enum CREATED, CONFIRMED)

\\\&#x20;   │   │   │   ├── OrderRepository.java

\\\&#x20;   │   │   │   ├── OrderService.java       (cria pedido + publica evento)

\\\&#x20;   │   │   │   ├── OrderController.java    (POST/GET /api/orders)

\\\&#x20;   │   │   │   └── dto/

\\\&#x20;   │   │   │       ├── CreateOrderRequest.java

\\\&#x20;   │   │   │       └── OrderResponse.java

\\\&#x20;   │   │   └── messaging/

\\\&#x20;   │   │       ├── OrderCreatedEvent.java  (evento publicado no Kafka)

\\\&#x20;   │   │       ├── OrderEventPublisher.java

\\\&#x20;   │   │       └── OrderConfirmationConsumer.java

\\\&#x20;   │   └── resources/

\\\&#x20;   │       └── application.yml

\\\&#x20;   └── test/

\\\&#x20;       └── java/com/pedidos/

\\\&#x20;           ├── order/OrderServiceTest.java

\\\&#x20;           └── messaging/OrderConfirmationConsumerTest.java

```



\## 4. Sessão 1 — base sem Kafka (\~1h30)



Objetivo: API criando e listando pedidos no PostgreSQL. Kafka entra na sessão 2.



\*\*Antes de codar (5 min):\*\* gere o projeto pelo link da seção 2, descompacte e abra na sua IDE. O Initializr cria um `application.yml` vazio em `src/main/resources/` — apague esse arquivo e crie o `application.yml` do Passo 2 no lugar (ter os dois gera confusão sobre qual configuração vale). Suba o Docker Compose do Passo 1 \*\*antes\*\* de rodar qualquer teste: o teste `contextLoads` que o Initializr gera carrega o contexto inteiro, incluindo o JPA, e falha com "connection refused" se o PostgreSQL não estiver de pé — isso é o banco desligado, não erro do seu código.



\*\*Passo 1 — `docker-compose.yml`\*\* (Kafka em modo KRaft, sem Zookeeper, + PostgreSQL):



```yaml

services:

\\\&#x20; kafka:

\\\&#x20;   image: apache/kafka:4.4.0

\\\&#x20;   container\\\\\\\_name: pedidos-kafka

\\\&#x20;   ports:

\\\&#x20;     - "9092:9092"

\\\&#x20;   environment:

\\\&#x20;     KAFKA\\\\\\\_NODE\\\\\\\_ID: 1

\\\&#x20;     KAFKA\\\\\\\_PROCESS\\\\\\\_ROLES: broker,controller

\\\&#x20;     KAFKA\\\\\\\_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093

\\\&#x20;     KAFKA\\\\\\\_ADVERTISED\\\\\\\_LISTENERS: PLAINTEXT://localhost:9092

\\\&#x20;     KAFKA\\\\\\\_CONTROLLER\\\\\\\_LISTENER\\\\\\\_NAMES: CONTROLLER

\\\&#x20;     KAFKA\\\\\\\_LISTENER\\\\\\\_SECURITY\\\\\\\_PROTOCOL\\\\\\\_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT

\\\&#x20;     KAFKA\\\\\\\_CONTROLLER\\\\\\\_QUORUM\\\\\\\_VOTERS: 1@localhost:9093

\\\&#x20;     KAFKA\\\\\\\_OFFSETS\\\\\\\_TOPIC\\\\\\\_REPLICATION\\\\\\\_FACTOR: 1

\\\&#x20;     KAFKA\\\\\\\_TRANSACTION\\\\\\\_STATE\\\\\\\_LOG\\\\\\\_REPLICATION\\\\\\\_FACTOR: 1

\\\&#x20;     KAFKA\\\\\\\_TRANSACTION\\\\\\\_STATE\\\\\\\_LOG\\\\\\\_MIN\\\\\\\_ISR: 1

\\\&#x20;     KAFKA\\\\\\\_GROUP\\\\\\\_INITIAL\\\\\\\_REBALANCE\\\\\\\_DELAY\\\\\\\_MS: 0

\\\&#x20;     KAFKA\\\\\\\_AUTO\\\\\\\_CREATE\\\\\\\_TOPICS\\\\\\\_ENABLE: "true"



\\\&#x20; postgres:

\\\&#x20;   image: postgres:19

\\\&#x20;   container\\\\\\\_name: pedidos-postgres

\\\&#x20;   ports:

\\\&#x20;     - "5432:5432"

\\\&#x20;   environment:

\\\&#x20;     POSTGRES\\\\\\\_DB: pedidos

\\\&#x20;     POSTGRES\\\\\\\_USER: pedidos

\\\&#x20;     POSTGRES\\\\\\\_PASSWORD: pedidos

```



Suba com `docker compose up -d` e confira com `docker ps`.



\*\*Passo 2 — `application.yml`:\*\*



```yaml

spring:

\\\&#x20; datasource:

\\\&#x20;   url: jdbc:postgresql://localhost:5432/pedidos

\\\&#x20;   username: pedidos

\\\&#x20;   password: pedidos

\\\&#x20; jpa:

\\\&#x20;   hibernate:

\\\&#x20;     ddl-auto: update

\\\&#x20;   show-sql: true

\\\&#x20; kafka:

\\\&#x20;   bootstrap-servers: localhost:9092

\\\&#x20;   producer:

\\\&#x20;     key-serializer: org.apache.kafka.common.serialization.StringSerializer

\\\&#x20;     # Spring Kafka 4 + Jackson 3: use JacksonJsonSerializer.

\\\&#x20;     # JsonSerializer (sem "Jackson" no nome) é a classe do Jackson 2, depreciada.

\\\&#x20;     value-serializer: org.springframework.kafka.support.serializer.JacksonJsonSerializer

\\\&#x20;   consumer:

\\\&#x20;     group-id: pedidos-confirmacao

\\\&#x20;     auto-offset-reset: earliest

\\\&#x20;     key-deserializer: org.apache.kafka.common.serialization.StringDeserializer

\\\&#x20;     value-deserializer: org.springframework.kafka.support.serializer.JacksonJsonDeserializer

\\\&#x20;     properties:

\\\&#x20;       spring.json.trusted.packages: com.pedidos.messaging

```



\*\*Passo 3 — entidade e repositório:\*\*



```java

@Entity

@Table(name = "orders")

public class Order {

\\\&#x20;   @Id

\\\&#x20;   @GeneratedValue(strategy = GenerationType.IDENTITY)

\\\&#x20;   private Long id;



\\\&#x20;   private String customerName;

\\\&#x20;   private BigDecimal totalAmount;



\\\&#x20;   @Enumerated(EnumType.STRING)

\\\&#x20;   private OrderStatus status;



\\\&#x20;   private LocalDateTime createdAt;



\\\&#x20;   protected Order() {

\\\&#x20;       // exigido pelo JPA

\\\&#x20;   }

\\\&#x20;   // demais construtores, getters e setters

}

```



`OrderRepository extends JpaRepository<Order, Long>` — uma linha.



\*\*Passo 4 — DTOs, service e controller:\*\*



\- `CreateOrderRequest`: `customerName` (`@NotBlank`), `totalAmount` (`@NotNull @Positive`).

\- `OrderService.create(request)`: monta o `Order` com status `CREATED` e `createdAt = LocalDateTime.now()`, salva e retorna. (Na sessão 2, ele também publica o evento.)

\- `OrderController`: `POST /api/orders` (201 + corpo), `GET /api/orders`, `GET /api/orders/{id}` (404 se não existir). No `POST`, o parâmetro precisa ser `@Valid @RequestBody CreateOrderRequest` — sem o `@Valid`, as anotações `@NotBlank`/`@Positive` do DTO são ignoradas silenciosamente e pedido inválido entra no banco.



\*\*Passo 5 — primeiro teste\*\* (`OrderServiceTest`): com Mockito (`@ExtendWith(MockitoExtension.class)`, `@Mock` no `OrderRepository`), chame `create(...)` e verifique que o pedido salvo tem status `CREATED` e o total certo. Rode `./mvnw test` com o Compose de pé (o `contextLoads` gerado também roda e precisa do banco). Atenção ao strict stubs do Mockito: mock configurado e não usado faz o teste falhar — configure só o que o teste realmente chama.



\*\*Marco da sessão 1:\*\* `POST /api/orders` funcionando e o teste verde. Teste concreto, com a aplicação rodando (`./mvnw spring-boot:run`):



```bash

curl -i -X POST http://localhost:8080/api/orders \\\\\\\\

\\\&#x20; -H "Content-Type: application/json" \\\\\\\\

\\\&#x20; -d '{"customerName":"Ana","totalAmount":199.90}'

\\\\# esperado: HTTP 201 e um JSON com "status":"CREATED"



curl -i -X POST http://localhost:8080/api/orders \\\\\\\\

\\\&#x20; -H "Content-Type: application/json" \\\\\\\\

\\\&#x20; -d '{"customerName":"","totalAmount":-5}'

\\\\# esperado: HTTP 400 (o @Valid barrou) — se voltar 201, falta o @Valid no controller

```



\## 5. Sessão 2 — Kafka de verdade (\~1h30)



\*\*Passo 1 — o evento\*\* (um `record` simples, serializado como JSON):



```java

public record OrderCreatedEvent(Long orderId, String customerName, BigDecimal totalAmount) {}

```



\*\*Passo 2 — o publisher:\*\*



```java

@Component

public class OrderEventPublisher {

\\\&#x20;   private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;



\\\&#x20;   public OrderEventPublisher(KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate) {

\\\&#x20;       this.kafkaTemplate = kafkaTemplate;

\\\&#x20;   }



\\\&#x20;   public void publishOrderCreated(Order order) {

\\\&#x20;       var event = new OrderCreatedEvent(order.getId(), order.getCustomerName(), order.getTotalAmount());

\\\&#x20;       // A chave é o id do pedido: garante que eventos do mesmo pedido

\\\&#x20;       // caiam na mesma partição e mantenham a ordem entre si.

\\\&#x20;       kafkaTemplate.send("orders.created", String.valueOf(order.getId()), event);

\\\&#x20;   }

}

```



Nota: o `send` é assíncrono — ele agenda o envio e retorna na hora, sem esperar o broker confirmar. Para este projeto de aprendizado está ótimo; se quiser enxergar falhas de envio, encadeie `.whenComplete((result, ex) -> { ... })` e registre o erro no log. Na entrevista, saiba dizer isso: \*"o producer é assíncrono; em produção eu trataria a falha com callback/log e avaliaria o padrão outbox para não perder evento se o banco salvar e o envio falhar"\*. Essa frase mostra maturidade sem complicar o código agora.



\*\*Passo 3 — ligue no service:\*\* no fim de `OrderService.create(...)`, depois de salvar, chame `publisher.publishOrderCreated(savedOrder)`.



\*\*Passo 4 — o consumer\*\* (no Spring Boot você não precisa de `@EnableKafka`: o starter do Boot já registra a infraestrutura de listeners):



```java

@Component

public class OrderConfirmationConsumer {

\\\&#x20;   private static final Logger log = LoggerFactory.getLogger(OrderConfirmationConsumer.class);

\\\&#x20;   private final OrderRepository repository;



\\\&#x20;   public OrderConfirmationConsumer(OrderRepository repository) {

\\\&#x20;       this.repository = repository;

\\\&#x20;   }



\\\&#x20;   @KafkaListener(topics = "orders.created", groupId = "pedidos-confirmacao")

\\\&#x20;   public void onOrderCreated(OrderCreatedEvent event) {

\\\&#x20;       repository.findById(event.orderId()).ifPresent(order -> {

\\\&#x20;           order.setStatus(OrderStatus.CONFIRMED);

\\\&#x20;           repository.save(order);

\\\&#x20;           log.info("Pedido {} confirmado para {}", order.getId(), order.getCustomerName());

\\\&#x20;       });

\\\&#x20;   }

}

```



\*\*Passo 5 — veja funcionando ponta a ponta:\*\*



1\. Suba o Compose e a aplicação (`./mvnw spring-boot:run`).

2\. `POST /api/orders` com `{"customerName":"Ana","totalAmount":199.90}`.

3\. Nos logs, veja o consumer confirmar.

4\. `GET /api/orders/{id}` → status `CONFIRMED`.

5\. (Opcional, ótimo para aprender) leia o tópico direto no terminal:

&#x20;  `docker exec -it pedidos-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.created --from-beginning`



\*\*Marco da sessão 2:\*\* pedido criado vira `CONFIRMED` sozinho, via Kafka.



\## 6. Sessão 3 — testes, README e GitHub (\~1h)



\*\*Testes a escrever:\*\*



\- `OrderServiceTest`: além do da sessão 1, verifique que `create(...)` chama `publisher.publishOrderCreated(...)` (mock do publisher + `verify`).

\- `OrderConfirmationConsumerTest`: mock do repositório retornando um pedido `CREATED`; chame `onOrderCreated(event)`; verifique que o status virou `CONFIRMED` e `save` foi chamado.



\*\*README do repositório\*\* — inclua: o que o projeto faz, o diagrama do fluxo (pode ser o texto da seção 1), como rodar (`docker compose up -d` + `./mvnw spring-boot:run`), um exemplo de `POST` com curl, e uma seção "o que aprendi" com 3–4 linhas sobre Kafka. Recrutador lê README antes do código.



\*\*Publique no GitHub\*\* como repositório público `pedidos-kafka`. Depois me avise: eu atualizo seu currículo e os kits de candidatura com a evidência nova (Kafka deixa de ser gap).



\## 7. Conceitos de Kafka para dominar (estude junto)



\- \*\*Tópico\*\*: canal nomeado onde os eventos são publicados (`orders.created`).

\- \*\*Producer / Consumer\*\*: quem publica / quem lê. No seu projeto, a API é producer e o confirmador é consumer.

\- \*\*Partição\*\*: o tópico é dividido em partições para paralelismo; a ordem das mensagens só é garantida \*\*dentro\*\* de uma partição.

\- \*\*Chave da mensagem\*\*: mensagens com a mesma chave caem na mesma partição — por isso usamos o id do pedido como chave.

\- \*\*Consumer group\*\*: consumidores do mesmo grupo dividem as partições entre si; é assim que o consumo escala. Seu grupo: `pedidos-confirmacao`.

\- \*\*Offset\*\*: a posição de leitura de cada consumidor no tópico; `auto-offset-reset: earliest` faz um grupo novo ler desde o início.

\- \*\*KRaft\*\*: desde o Kafka 4.0, o Kafka roda só em modo KRaft (sem ZooKeeper) — é o modo do seu Compose, e um bom ponto para mencionar na entrevista.

\- \*\*Por que mensageria em vez de chamada direta?\*\* Desacoplamento: quem cria o pedido não espera a confirmação; se o consumidor cair, o evento fica retido no tópico e é processado quando ele voltar. Essa é a resposta que a entrevista quer ouvir.

\- \*\*Serialização JSON no Spring Kafka 4:\*\* o Spring Boot 4 usa Jackson 3, então o serializer certo é `JacksonJsonSerializer`/`JacksonJsonDeserializer`; as classes `JsonSerializer`/`JsonDeserializer` são Jackson 2 e estão depreciadas. E o `spring.json.trusted.packages` limita quais pacotes o consumer aceita desserializar — é uma trava de segurança, não burocracia. Saber explicar isso mostra que você lê a documentação da versão que usa, não só copia tutorial antigo.



\## 8. Erros comuns (e como sair deles)



\- \*\*Consumer não recebe nada:\*\* confira `group-id` igual nos dois lugares e `spring.json.trusted.packages` apontando para o pacote do evento. Veja os logs de inicialização do listener.

\- \*\*Erro de desserialização JSON:\*\* o `JacksonJsonDeserializer` precisa confiar no pacote do evento — é o `spring.json.trusted.packages` do `application.yml`, apontando para `com.pedidos.messaging`. A mensagem típica é "The class ... is not in the trusted packages".

\- \*\*Erro estranho de Jackson / `ObjectMapper`:\*\* você provavelmente misturou as duas famílias — no Boot 4 o JSON é Jackson 3 (`tools.jackson`), e as classes `JsonSerializer`/`JsonDeserializer` do Spring Kafka são Jackson 2. Confira se o `application.yml` usa `JacksonJsonSerializer`/`JacksonJsonDeserializer` e não importe `com.fasterxml.jackson.databind.ObjectMapper` no seu código (as anotações `@JsonProperty` etc. continuam em `com.fasterxml.jackson.annotation`, isso é normal).

\- \*\*`KafkaTemplate` não encontrado / bean ausente:\*\* no Boot 4 a autoconfiguração do Kafka vem do starter do Boot (`spring-boot-starter-kafka`, que o Initializr adiciona ao escolher "Spring for Apache Kafka"). Se o seu `pom.xml` só tiver `spring-kafka` sem o starter do Boot, volte ao Initializr e regenere — não tente consertar na mão.

\- \*\*Kafka não sobe:\*\* rode `docker logs pedidos-kafka`; na maioria das vezes é porta 9092 ocupada ou o Compose antigo ainda de pé (`docker compose down` e suba de novo).

\- \*\*Pedido fica `CREATED` para sempre:\*\* o consumer provavelmente não está rodando ou caiu com exceção — olhe o log da aplicação logo após o `POST`.



\## 9. Checklist de evidência (quando terminar)



\- \[ ] Repositório público no GitHub com README completo

\- \[ ] `docker compose up -d` + `./mvnw spring-boot:run` sobe tudo do zero

\- \[ ] `POST /api/orders` → pedido vira `CONFIRMED` via Kafka (demonstrable em 1 minuto)

\- \[ ] Testes verdes cobrindo service e consumer

\- \[ ] Você sabe explicar: tópico, partição, chave, consumer group, offset e por que mensageria



Quando o checklist estiver completo, me avisa que eu atualizo o currículo e os kits — e a Firedev, se reabrir, passa a ser encaixe forte.

