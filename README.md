# Notification Service

Part of the [Distributed Payment Processing System](https://github.com/darshanPC25/payment-processing-system).

The Notification Service is a fully decoupled, event-driven microservice that listens to payment events from Kafka and sends email confirmations to both the sender and receiver of every successful transaction. Because it operates independently via Kafka, a failure here has zero impact on payment processing.

---

## Table of Contents

- [Responsibilities](#responsibilities)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Event Flow](#event-flow)
- [Email Templates](#email-templates)
- [Running Locally](#running-locally)
- [Viewing Emails](#viewing-emails)

---

## Responsibilities

- Consume payment events from the Kafka `payment-events` topic
- Send email confirmation to the sender after a payment is processed
- Send email confirmation to the receiver after a payment is received
- Handle email delivery failures gracefully without affecting the payment flow

---

## Architecture

![Notification Service LLD](https://github.com/darshanPC25/payment-processing-system/blob/main/docs/LLD-notification-service.png)

```
Kafka Topic: payment-events
  └── Event Consumer
        └── Notification Logic
              ├── Email to Sender  →  Mail Server (MailHog)
              └── Email to Receiver  →  Mail Server (MailHog)
```

This service has no REST endpoints and no database. It is purely reactive — it only wakes up when a Kafka event arrives.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Java 17 |
| Framework | Spring Boot 4.x |
| Message Broker | Apache Kafka |
| Email | JavaMailSender + MailHog (SMTP simulation) |
| Build | Maven |

---

## Project Structure

```
src/main/java/com/darshanpc/notificationservice/
├── kafka/
│   └── KafkaConsumer.java          ← listens to payment-events topic
├── model/
│   └── NotificationEvent.java      ← maps incoming Kafka payload
├── security/
│   └── SecurityConfig.java         ← permits all (no auth needed)
└── service/
    └── NotificationService.java    ← builds and sends emails
```

---

## Event Flow

1. Transaction Service publishes a payment event to Kafka after a successful payment
2. `KafkaConsumer` receives the event and deserializes it into a `NotificationEvent`
3. `NotificationService` sends two emails:
   - To the sender: "Your payment of ₹X has been sent"
   - To the receiver: "You have received a payment of ₹X"
4. If email delivery fails, the error is logged — it does not affect the payment or retry the Kafka offset

### Kafka Event Payload

```json
{
  "id": "transaction-uuid",
  "senderId": "uuid",
  "receiverId": "uuid",
  "senderEmail": "alice@example.com",
  "receiverEmail": "bob@example.com",
  "amount": 500.00,
  "status": "SUCCESS",
  "idempotencyKey": "txn-001"
}
```

---

## Email Templates

### Sender Email
```
Subject: Payment Sent - txn-001

Your payment of 500.00 has been sent successfully.
Transaction ID: <uuid>
Status: SUCCESS
```

### Receiver Email
```
Subject: Payment Received - alice@example.com

You have received a payment of 500.00.
Transaction ID: <uuid>
Status: SUCCESS
```

---

## Running Locally

### Prerequisites
- Java 17+
- Maven
- Docker (for Kafka and MailHog)

### 1. Start infrastructure

From the parent repo:
```bash
docker-compose up -d kafka zookeeper mailhog
```

### 2. Run the service

```bash
mvn spring-boot:run
```

Service starts on `http://localhost:8083`

No `.env` file needed — this service has no database.

---

## Viewing Emails

MailHog provides a local web UI to view all emails sent by the system.

Open [http://localhost:8025](http://localhost:8025) in your browser after triggering a payment.

You should see two emails arrive — one for the sender and one for the receiver.

---

## Why Kafka Instead of Direct REST?

A direct REST call from Transaction Service to Notification Service would create a hard dependency — if the Notification Service is slow or down, payments would slow down or fail too.

With Kafka:
- Transaction Service publishes and moves on immediately
- Notification Service processes events independently at its own pace
- A Notification Service restart picks up missed events automatically (via `auto-offset-reset: earliest`)
- New consumers (audit logs, analytics) can be added without touching any existing service

---

## Part of

This service is part of the **Distributed Payment Processing System**.

| Service | Repo |
|---|---|
| Account Service | [payment-processing-account-service](https://github.com/darshanPC25/payment-processing-account-service) |
| Transaction Service | [payment-processing-transaction-service](https://github.com/darshanPC25/payment-processing-transaction-service) |
| Notification Service | You are here |
| System Overview | [payment-processing-system](https://github.com/darshanPC25/payment-processing-system) |
