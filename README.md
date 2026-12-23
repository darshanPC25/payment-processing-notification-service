# Notification Service

Part of **darshanPay**. Listens to Kafka and emails both sides of every payment and refund. Runs on port **8083**.

To run the whole system, use the start script in [payment-processing-system](https://github.com/darshanPC25/payment-processing-system).

## What it sends

One payment and its refund, as they arrive in MailHog. Each person gets their own email. The addresses are demo data.

![MailHog inbox with Payment Sent, Payment Received, Refund Sent and Refund Received emails](docs/screenshots/emails.png)

## How it works

- Reads topic `payment-events` in consumer group `notification-group`.
- Sends "Payment Sent" to the sender and "Payment Received" to the receiver, or the refund versions.
- If email fails, it retries with growing pauses for about a minute, then moves the event to `payment-events-dlt`. An email that already went out is not repeated.
- Unreadable events go straight to `payment-events-dlt` and do not block the ones behind them.
- Kafka can deliver an event twice, so sent emails are remembered. That memory is lost on restart, so a duplicate email is possible right after one.

Nothing reads `payment-events-dlt` automatically. To see what is parked there:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic payment-events-dlt --from-beginning
```

Event format:

```json
{
  "id": "uuid", "type": "PAYMENT or REFUND",
  "senderId": "uuid", "receiverId": "uuid",
  "senderEmail": "a@example.com", "receiverEmail": "b@example.com",
  "amount": 200.00, "status": "SUCCESS", "idempotencyKey": "..."
}
```

The only HTTP endpoint is `GET /health`. It returns 503 until the consumer is connected to Kafka.

## Configuration

Read from environment variables, `.env` in this folder, or `../payment-processing-system/.env`.

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `MAIL_HOST`, `MAIL_PORT` | `localhost`, `1025` (MailHog) |
| `MAIL_USERNAME`, `MAIL_PASSWORD` | empty |
| `MAIL_SMTP_AUTH`, `MAIL_SMTP_STARTTLS` | `false`, `false` |
| `MAIL_FROM` | `noreply@darshanpc.com` |
| `NOTIFICATION_SERVICE_PORT` | `8083` |

## Run and test

Needs Java 17+.

```bash
./mvnw spring-boot:run     # Windows: .\mvnw.cmd spring-boot:run
./mvnw test                # embedded Kafka broker, no setup needed
```

Locally, read the emails at http://localhost:8025.
