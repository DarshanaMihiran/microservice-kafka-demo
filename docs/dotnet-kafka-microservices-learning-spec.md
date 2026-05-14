# .NET Kafka Event-Driven Microservices Learning Project

## Project Goal

Build a small event-driven microservices system using **.NET**, **Kafka**, and **Docker**.

The purpose of this project is to understand how microservices communicate asynchronously using Kafka events instead of direct HTTP calls.

This project should help with:

- Understanding Kafka producers and consumers
- Understanding event-driven architecture
- Understanding microservice boundaries
- Learning how services communicate through events
- Practicing real-world patterns like retries, dead-letter topics, idempotency, and eventual consistency
- Building an interview-friendly project that can be explained clearly

---

## Business Scenario

Build a small **Mini E-Commerce Order Processing System**.

The system has 3 microservices:

1. **Order Service**
2. **Inventory Service**
3. **Payment Service**

The main flow is:

1. Customer places an order.
2. Order Service creates the order.
3. Order Service publishes an `OrderCreated` event to Kafka.
4. Inventory Service consumes `OrderCreated`.
5. Inventory Service checks and reserves stock.
6. Inventory Service publishes either:
   - `InventoryReserved`
   - `InventoryReservationFailed`
7. Payment Service consumes `InventoryReserved`.
8. Payment Service processes payment.
9. Payment Service publishes either:
   - `PaymentCompleted`
   - `PaymentFailed`
10. Order Service consumes final events and updates the order status.

---

## Architecture Overview

```text
Client
  |
  v
Order Service
  |
  | publishes OrderCreated
  v
Kafka Topic: order-created
  |
  v
Inventory Service
  |
  | publishes InventoryReserved / InventoryReservationFailed
  v
Kafka Topics:
  - inventory-reserved
  - inventory-reservation-failed
  |
  v
Payment Service
  |
  | publishes PaymentCompleted / PaymentFailed
  v
Kafka Topics:
  - payment-completed
  - payment-failed
  |
  v
Order Service consumes final result and updates order status
```

---

## Services

## 1. Order Service

### Responsibility

The Order Service is responsible for:

- Creating customer orders
- Saving order details
- Publishing `OrderCreated` events
- Listening to final result events
- Updating order status

### Database

Use a separate database for the Order Service.

For local learning, SQLite is enough.

Example database name:

```text
orders.db
```

### API Endpoints

```http
POST /orders
GET /orders/{orderId}
GET /orders
```

### Order Statuses

```text
Pending
InventoryReserved
Completed
Cancelled
Failed
```

### Produces Events

```text
OrderCreated
```

### Consumes Events

```text
InventoryReserved
InventoryReservationFailed
PaymentCompleted
PaymentFailed
```

### Kafka Topics Used By Order Service

Consumes:

```text
inventory-reserved
inventory-reservation-failed
payment-completed
payment-failed
```

Produces:

```text
order-created
```

---

## 2. Inventory Service

### Responsibility

The Inventory Service is responsible for:

- Managing product stock
- Listening to new order events
- Reserving stock
- Publishing stock reservation result events

### Database

Use a separate database for the Inventory Service.

Example database name:

```text
inventory.db
```

### API Endpoints

```http
GET /products
GET /products/{productId}
POST /products
PUT /products/{productId}/stock
```

### Consumes Events

```text
OrderCreated
```

### Produces Events

```text
InventoryReserved
InventoryReservationFailed
```

### Kafka Topics Used By Inventory Service

Consumes:

```text
order-created
```

Produces:

```text
inventory-reserved
inventory-reservation-failed
```

### Business Rule

When `OrderCreated` is received:

- Check if all products are available.
- If all items are available:
  - Reduce stock.
  - Save reservation details.
  - Publish `InventoryReserved`.
- If one or more items are not available:
  - Do not reduce stock.
  - Publish `InventoryReservationFailed`.

---

## 3. Payment Service

### Responsibility

The Payment Service is responsible for:

- Listening to successful inventory reservation events
- Simulating payment processing
- Saving payment records
- Publishing payment result events

### Database

Use a separate database for the Payment Service.

Example database name:

```text
payments.db
```

### API Endpoints

```http
GET /payments
GET /payments/{paymentId}
GET /payments/order/{orderId}
```

### Consumes Events

```text
InventoryReserved
```

### Produces Events

```text
PaymentCompleted
PaymentFailed
```

### Kafka Topics Used By Payment Service

Consumes:

```text
inventory-reserved
```

Produces:

```text
payment-completed
payment-failed
```

### Business Rule

When `InventoryReserved` is received:

- Simulate payment processing.
- If payment is successful:
  - Save payment record.
  - Publish `PaymentCompleted`.
- If payment fails:
  - Save failed payment record.
  - Publish `PaymentFailed`.

For learning purposes, payment success/failure can be random.

Example:

```text
80% success
20% failure
```

---

## Kafka Topics

Create these Kafka topics:

```text
order-created
inventory-reserved
inventory-reservation-failed
payment-completed
payment-failed
```

Optional later topics:

```text
order-completed
order-cancelled
stock-released
payment-refund-requested
dead-letter-topic
```

---

## Event Contracts

Create a shared class library for event contracts.

Recommended project:

```text
ECommerce.Shared.Contracts
```

All services can reference this shared project for event models.

---

## Common Event Metadata

Every event should have common metadata.

```json
{
  "eventId": "a unique id",
  "eventType": "OrderCreated",
  "correlationId": "same id across the full order flow",
  "occurredAt": "2026-05-14T10:30:00Z",
  "version": 1
}
```

### Why Correlation ID Is Important

The same `correlationId` should travel through the full flow.

Example:

```text
OrderCreated
InventoryReserved
PaymentCompleted
```

All of these should contain the same `correlationId`.

This helps trace one business process across multiple services.

---

## Event: OrderCreated

### Topic

```text
order-created
```

### Produced By

```text
Order Service
```

### Consumed By

```text
Inventory Service
```

### Example JSON

```json
{
  "eventId": "7e94d1e4-00d1-41a1-a9db-ef5fbbf9fc01",
  "eventType": "OrderCreated",
  "correlationId": "ORD-1001",
  "occurredAt": "2026-05-14T10:30:00Z",
  "version": 1,
  "orderId": "ORD-1001",
  "customerId": "CUS-001",
  "items": [
    {
      "productId": "P001",
      "quantity": 2,
      "unitPrice": 75.00
    }
  ],
  "totalAmount": 150.00
}
```

---

## Event: InventoryReserved

### Topic

```text
inventory-reserved
```

### Produced By

```text
Inventory Service
```

### Consumed By

```text
Payment Service
Order Service
```

### Example JSON

```json
{
  "eventId": "e4d0bc56-b8f6-4e03-a6dd-e0c731a94e92",
  "eventType": "InventoryReserved",
  "correlationId": "ORD-1001",
  "occurredAt": "2026-05-14T10:31:00Z",
  "version": 1,
  "orderId": "ORD-1001",
  "reservedItems": [
    {
      "productId": "P001",
      "quantity": 2
    }
  ]
}
```

---

## Event: InventoryReservationFailed

### Topic

```text
inventory-reservation-failed
```

### Produced By

```text
Inventory Service
```

### Consumed By

```text
Order Service
```

### Example JSON

```json
{
  "eventId": "d4d92d11-91e7-4944-9c08-30b0f6f9b8f3",
  "eventType": "InventoryReservationFailed",
  "correlationId": "ORD-1001",
  "occurredAt": "2026-05-14T10:31:00Z",
  "version": 1,
  "orderId": "ORD-1001",
  "reason": "Insufficient stock",
  "failedItems": [
    {
      "productId": "P001",
      "requestedQuantity": 2,
      "availableQuantity": 1
    }
  ]
}
```

---

## Event: PaymentCompleted

### Topic

```text
payment-completed
```

### Produced By

```text
Payment Service
```

### Consumed By

```text
Order Service
```

### Example JSON

```json
{
  "eventId": "9857d17e-7f53-4d48-95b1-b6dbf6d5c034",
  "eventType": "PaymentCompleted",
  "correlationId": "ORD-1001",
  "occurredAt": "2026-05-14T10:32:00Z",
  "version": 1,
  "orderId": "ORD-1001",
  "paymentId": "PAY-9001",
  "amount": 150.00,
  "status": "Completed"
}
```

---

## Event: PaymentFailed

### Topic

```text
payment-failed
```

### Produced By

```text
Payment Service
```

### Consumed By

```text
Order Service
```

### Example JSON

```json
{
  "eventId": "0775d2a1-d36e-4b2e-a1dc-898b48b2cf01",
  "eventType": "PaymentFailed",
  "correlationId": "ORD-1001",
  "occurredAt": "2026-05-14T10:32:00Z",
  "version": 1,
  "orderId": "ORD-1001",
  "paymentId": "PAY-9002",
  "amount": 150.00,
  "reason": "Card payment failed"
}
```

---

## Recommended Solution Structure

```text
ECommerce.KafkaDemo/
  src/
    ECommerce.OrderService/
      Controllers/
      Data/
      Entities/
      Kafka/
      Services/
      Program.cs
      appsettings.json

    ECommerce.InventoryService/
      Controllers/
      Data/
      Entities/
      Kafka/
      Services/
      Program.cs
      appsettings.json

    ECommerce.PaymentService/
      Controllers/
      Data/
      Entities/
      Kafka/
      Services/
      Program.cs
      appsettings.json

    ECommerce.Shared.Contracts/
      Events/
      Models/

  tests/
    ECommerce.OrderService.Tests/
    ECommerce.InventoryService.Tests/
    ECommerce.PaymentService.Tests/

  docker-compose.yml
  README.md
```

---

## Recommended Technology Stack

Use:

```text
.NET 8 or .NET 9
ASP.NET Core Web API
Entity Framework Core
SQLite
Kafka
Docker Compose
Confluent.Kafka NuGet package
Swagger / OpenAPI
xUnit
Moq or NSubstitute
```

### Kafka Client

Use:

```text
Confluent.Kafka
```

This is the commonly used .NET client for Apache Kafka.

---

## Docker Compose Requirements

The local environment should run:

```text
Kafka
Kafka UI
Order Service
Inventory Service
Payment Service
```

For learning, Kafka UI is very useful because it lets you see:

- Topics
- Messages
- Consumer groups
- Partitions
- Offsets

Recommended Kafka UI container:

```text
provectuslabs/kafka-ui
```

---

## Local Ports

Recommended ports:

```text
Order Service:      http://localhost:5001
Inventory Service:  http://localhost:5002
Payment Service:    http://localhost:5003
Kafka Broker:       localhost:9092
Kafka UI:           http://localhost:8080
```

---

## Kafka Producer Requirements

Create a reusable Kafka producer wrapper.

Example interface:

```csharp
public interface IKafkaProducer
{
    Task ProduceAsync<TEvent>(
        string topic,
        string key,
        TEvent @event,
        CancellationToken cancellationToken = default);
}
```

Producer responsibilities:

- Serialize event to JSON
- Publish message to Kafka
- Use `orderId` as Kafka message key where applicable
- Log successful publishing
- Log publishing failures

Recommended Kafka message key:

```text
orderId
```

Why?

Kafka guarantees ordering only within a partition. Using `orderId` as the key helps events for the same order go to the same partition.

---

## Kafka Consumer Requirements

Create Kafka consumers as background services.

Use:

```csharp
BackgroundService
```

Each service can have one or more consumers.

Example:

```text
Order Service
  - PaymentCompletedConsumer
  - PaymentFailedConsumer
  - InventoryReservedConsumer
  - InventoryReservationFailedConsumer

Inventory Service
  - OrderCreatedConsumer

Payment Service
  - InventoryReservedConsumer
```

Consumer responsibilities:

- Subscribe to the correct topic
- Deserialize JSON event
- Process the event
- Update local database
- Publish next event if needed
- Log success and failure

---

## Consumer Group Recommendations

Use one consumer group per service.

```text
order-service-group
inventory-service-group
payment-service-group
```

Example:

```text
Inventory Service consumes order-created using group: inventory-service-group
Payment Service consumes inventory-reserved using group: payment-service-group
Order Service consumes payment-completed using group: order-service-group
```

---

## Database Design

## Order Service Tables

### Orders

```text
Id
OrderId
CustomerId
TotalAmount
Status
CreatedAt
UpdatedAt
```

### OrderItems

```text
Id
OrderId
ProductId
Quantity
UnitPrice
```

### ProcessedEvents

```text
Id
EventId
EventType
ProcessedAt
```

---

## Inventory Service Tables

### Products

```text
Id
ProductId
Name
AvailableQuantity
UnitPrice
CreatedAt
UpdatedAt
```

### InventoryReservations

```text
Id
ReservationId
OrderId
Status
CreatedAt
```

### InventoryReservationItems

```text
Id
ReservationId
ProductId
Quantity
```

### ProcessedEvents

```text
Id
EventId
EventType
ProcessedAt
```

---

## Payment Service Tables

### Payments

```text
Id
PaymentId
OrderId
Amount
Status
FailureReason
CreatedAt
UpdatedAt
```

### ProcessedEvents

```text
Id
EventId
EventType
ProcessedAt
```

---

## Important Pattern: Idempotency

Kafka can deliver messages more than once.

So every consumer should be idempotent.

### Simple Idempotency Rule

Before processing an event:

1. Check if `eventId` already exists in `ProcessedEvents`.
2. If yes, skip processing.
3. If no, process the event.
4. Save the `eventId` in `ProcessedEvents`.

This prevents duplicate processing.

Example issue without idempotency:

```text
OrderCreated is consumed twice.
Inventory is reduced twice.
Stock becomes incorrect.
```

---

## Important Pattern: At-Least-Once Processing

For this learning project, use at-least-once processing.

This means:

```text
An event may be processed more than once, but should not be lost.
```

To support this:

- Process the event first.
- Save changes.
- Then commit/store the Kafka offset.
- Use idempotency to safely handle duplicates.

---

## Important Pattern: Eventual Consistency

In this architecture, the order is not completed immediately.

Example:

```text
POST /orders
```

Response:

```json
{
  "orderId": "ORD-1001",
  "status": "Pending"
}
```

After a few seconds, the status may become:

```text
Completed
```

or:

```text
Failed
```

This is normal in event-driven systems.

---

## Implementation Phases

## Phase 1: Basic Solution Setup

Tasks:

- Create solution.
- Add 3 Web API projects.
- Add 1 shared contracts class library.
- Add Docker Compose with Kafka and Kafka UI.
- Add Swagger to all APIs.
- Run all services locally.

Expected output:

```text
Order Service running on port 5001
Inventory Service running on port 5002
Payment Service running on port 5003
Kafka UI running on port 8080
```

---

## Phase 2: Order Service Producer

Tasks:

- Implement Order Service database.
- Add `POST /orders`.
- Save order with `Pending` status.
- Publish `OrderCreated` event to Kafka topic `order-created`.

Test:

- Call `POST /orders`.
- Check Kafka UI.
- Confirm message appears in `order-created`.

---

## Phase 3: Inventory Service Consumer + Producer

Tasks:

- Implement Inventory Service database.
- Seed sample products.
- Consume `OrderCreated`.
- Check product stock.
- If stock is available:
  - Reduce stock.
  - Publish `InventoryReserved`.
- If stock is unavailable:
  - Publish `InventoryReservationFailed`.

Test:

- Place an order.
- Check product stock.
- Check Kafka UI for `inventory-reserved` or `inventory-reservation-failed`.

---

## Phase 4: Payment Service Consumer + Producer

Tasks:

- Implement Payment Service database.
- Consume `InventoryReserved`.
- Simulate payment.
- Save payment record.
- Publish `PaymentCompleted` or `PaymentFailed`.

Test:

- Place an order.
- Confirm payment event is published.

---

## Phase 5: Order Service Final Event Consumers

Tasks:

- Order Service should consume:
  - `InventoryReserved`
  - `InventoryReservationFailed`
  - `PaymentCompleted`
  - `PaymentFailed`
- Update order status based on the event.

Rules:

```text
InventoryReserved -> InventoryReserved
InventoryReservationFailed -> Cancelled
PaymentCompleted -> Completed
PaymentFailed -> Failed
```

Test:

- Place an order.
- Wait for event flow to complete.
- Call `GET /orders/{orderId}`.
- Confirm final status is updated.

---

## Phase 6: Reliability Improvements

Tasks:

- Add `ProcessedEvents` table to all services.
- Implement idempotency.
- Disable unsafe duplicate processing.
- Add structured logging.
- Add retry logic for temporary failures.
- Add dead-letter topic for failed messages.

Dead-letter topic example:

```text
dead-letter-topic
```

Dead-letter message should include:

```json
{
  "originalTopic": "order-created",
  "errorMessage": "Failed to process event",
  "payload": "{ original event json }",
  "failedAt": "2026-05-14T10:40:00Z"
}
```

---

## Phase 7: Optional Advanced Improvements

After the basic flow works, add:

- Outbox pattern
- Inbox pattern
- Schema versioning
- Dockerized services
- Health checks
- OpenTelemetry tracing
- Centralized logging
- Integration tests using Testcontainers
- Kafka topic creation using AdminClient
- Saga orchestration or choreography comparison

---

## Outbox Pattern - Optional Advanced Task

Problem:

```text
Order is saved to database, but event publishing fails.
```

This can cause inconsistent data.

Solution:

Use an Outbox table.

Order Service flow:

1. Save order.
2. Save `OrderCreated` event into `OutboxMessages` table.
3. Background worker reads unpublished outbox messages.
4. Worker publishes event to Kafka.
5. Worker marks outbox message as published.

Outbox table:

```text
Id
EventId
EventType
Payload
CreatedAt
PublishedAt
Status
RetryCount
```

For first implementation, direct publishing is okay.

For better real-world architecture, add the Outbox pattern later.

---

## Suggested API Requests

## Create Product

```http
POST http://localhost:5002/products
Content-Type: application/json

{
  "productId": "P001",
  "name": "Wireless Mouse",
  "availableQuantity": 10,
  "unitPrice": 75.00
}
```

---

## Create Order

```http
POST http://localhost:5001/orders
Content-Type: application/json

{
  "customerId": "CUS-001",
  "items": [
    {
      "productId": "P001",
      "quantity": 2,
      "unitPrice": 75.00
    }
  ]
}
```

Expected immediate response:

```json
{
  "orderId": "ORD-1001",
  "status": "Pending"
}
```

Expected final result after event processing:

```json
{
  "orderId": "ORD-1001",
  "status": "Completed"
}
```

---

## Recommended Codex Implementation Prompt

Use this prompt with Codex:

```text
I want to build a .NET Kafka event-driven microservices demo based on this specification.

Please implement it step by step.

Requirements:
- Use .NET 8 or .NET 9.
- Create 3 ASP.NET Core Web API services:
  1. ECommerce.OrderService
  2. ECommerce.InventoryService
  3. ECommerce.PaymentService
- Create shared contracts project:
  ECommerce.Shared.Contracts
- Use Kafka for asynchronous communication.
- Use Confluent.Kafka NuGet package.
- Use SQLite and EF Core for each service.
- Use Docker Compose for Kafka and Kafka UI.
- Use BackgroundService for Kafka consumers.
- Use JSON serialization for events.
- Use orderId as Kafka message key.
- Use correlationId for tracing one order flow.
- Use ProcessedEvents table to support idempotency.
- Add Swagger endpoints for all APIs.
- Add clear logging.
- Implement the project in phases:
  1. Solution and Docker Compose setup
  2. Order Service publishes OrderCreated
  3. Inventory Service consumes OrderCreated and publishes reservation events
  4. Payment Service consumes InventoryReserved and publishes payment events
  5. Order Service consumes final events and updates order status
  6. Add idempotency and basic retry/dead-letter handling

Start by creating the solution structure, Docker Compose file, shared event contracts, and the basic Order Service.
Do not implement everything at once. Complete one phase at a time and explain what changed after each phase.
```

---

## Interview Explanation

You can explain this project like this:

```text
I built a small event-driven order processing system using .NET microservices and Kafka.

The Order Service creates orders and publishes an OrderCreated event. The Inventory Service consumes that event, reserves stock, and publishes either InventoryReserved or InventoryReservationFailed. The Payment Service consumes InventoryReserved and publishes PaymentCompleted or PaymentFailed.

The services do not directly call each other for the main business flow. They communicate through Kafka topics. Each service owns its own database, and the system follows eventual consistency.

I also added idempotency using a ProcessedEvents table to prevent duplicate processing, because Kafka consumers can receive the same message more than once.
```

---

## Key Learning Points

After completing this project, you should understand:

- What Kafka topics are
- How Kafka producers work
- How Kafka consumers work
- How consumer groups work
- Why message keys matter
- Why event contracts matter
- Why idempotency is important
- What eventual consistency means
- How microservices can work without direct service-to-service calls
- How to design a simple choreography-based saga

---

## Suggested First Milestone

The first working milestone should be:

```text
POST /orders creates an order and publishes OrderCreated to Kafka.
```

Do not start with all 3 services at once.

Start small, verify each event in Kafka UI, and then continue to the next service.
