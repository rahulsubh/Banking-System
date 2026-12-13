# Banking System

A Java/Spring Boot microservices project for account management, money transfers, fraud checks, Razorpay payments, and transaction notifications. Services communicate synchronously over HTTP for account operations and asynchronously through Kafka for transaction, fraud, and notification events. Redis stores rate-limit, velocity, OTP, and fraud-baseline state.

## Services

| Service | Port | Responsibility |
|---|---:|---|
| API Gateway | 9999 | Routes account, transaction, and payment API requests; applies Redis-backed request rate limits. |
| Account Service | 8081 | Creates and reads accounts, maintains balances/status, and consumes transaction/fraud events. |
| Transaction Service | 8082 | Initiates transfers, stores transaction state, handles OTP verification and compensation. |
| Payment Service | 8083 | Creates Razorpay orders and processes payment webhooks. |
| Fraud Detection Service | 8084 | Consumes initiated transfers and applies velocity, average-amount, and balance checks. |
| Notification Service | 8085 | Consumes Kafka events and currently writes alert messages to application logs. |
| Redis | 6379 | Shared ephemeral state and API gateway rate limiting. |
| Kafka | 9092 | Event transport between services. |

`docker-compose.yml` starts Redis and Kafka/Zookeeper. MySQL is not included in that compose file; account, transaction, and payment services each expect a MySQL database on `localhost:3306` by default. Configure database and Razorpay credentials for your environment before starting the services. Do not commit real credentials.

## Money transfer flow

1. A client sends `POST /api/v1/transactions/transfer` through the gateway with sender account number, receiver account number, positive amount, and an optional description.
2. The transaction service calls the account service to deduct the amount from the sender. It then saves the transaction as `PROCESSING` and publishes `transaction.initiated`.
3. The fraud service consumes the event, fetches the sender's current balance from the account service, and runs its checks in order:
   - **Velocity:** a Redis counter per sender account increments, with a 60-second expiry. With the default limit of 5, count 6 is flagged.
   - **Amount:** compares the transfer against the sender's accepted historical average multiplied by the configured multiplier (default `3`). An amount strictly above the threshold is flagged. Only amounts that pass this check update the arithmetic running average; flagged amounts do not affect it.
   - **Balance:** flags amounts strictly above 90% of the current balance by default.
   The first failing check determines the reason; later checks are skipped.
4. If clean, fraud detection publishes `fraud.check.clean`. The transaction service changes the transaction to `COMPLETED` and publishes `transaction.completed`.
5. On `transaction.completed`, the account service credits the receiver, and the notification service logs debit and credit alerts.
6. If suspicious, fraud detection publishes `verification.required`. The transaction service changes the status to `PENDING_VERIFICATION`, stores a generated OTP in Redis for five minutes, and publishes `transaction.otp.generated`; the notification service logs the verification message.
7. The client submits `POST /api/v1/transactions/{transactionId}/verify?otp=...`. A correct OTP completes the transfer and emits `transaction.completed`. An expired OTP triggers a refund to the sender. An incorrect OTP emits `fraud.detected` (which blocks the sender account) and refunds the sender.

The transaction lifecycle is `PROCESSING` → either `COMPLETED` or `PENDING_VERIFICATION`; verification can complete it, while compensation sets it to `FLAGGED`.

## Payment flow

1. The client sends `POST /api/v1/payments/create-order` with an account number, amount, and optional description.
2. Payment service creates a Razorpay order, stores a `CREATED` payment record, and returns order details for checkout.
3. Razorpay calls `POST /api/v1/payments/webhook`. A captured payment is stored as `COMPLETED` and emits `payment.completed`; a failed payment is stored as `FAILED` and emits `payment.failed`.
4. The notification service consumes these topics and logs payment alerts.

## API endpoints

The gateway exposes the service paths below on port `9999`:

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/accounts` | Create an account. |
| `GET` | `/api/v1/accounts/{accountNumber}` | Get an account. |
| `GET` | `/api/v1/accounts/{accountNumber}/balance` | Get a balance. |
| `PUT` | `/api/v1/accounts/{accountNumber}/block` | Block an account. |
| `POST` | `/api/v1/transactions/transfer` | Initiate a transfer. |
| `GET` | `/api/v1/transactions/{transactionId}` | Get a transaction. |
| `GET` | `/api/v1/transactions/account/{accountNumber}` | Get sender transaction history. |
| `POST` | `/api/v1/transactions/{transactionId}/verify?otp={otp}` | Verify a pending transaction. |
| `POST` | `/api/v1/payments/create-order` | Create a Razorpay order. |
| `POST` | `/api/v1/payments/webhook` | Receive a Razorpay webhook. |

Account balance debit/credit endpoints are used internally by the transaction service and are also declared as account-service routes. Direct service ports are listed above.

## Kafka event map

| Topic | Producer | Consumer(s) | Purpose |
|---|---|---|---|
| `transaction.initiated` | Transaction Service | Fraud Detection Service | Run checks on a transfer. |
| `fraud.check.clean` | Fraud Detection Service | Transaction Service | Complete a clean transfer. |
| `verification.required` | Fraud Detection Service | Transaction Service | Generate and deliver an OTP for a suspicious transfer. |
| `transaction.otp.generated` | Transaction Service | Notification Service | Notify sender that verification is needed. |
| `transaction.completed` | Transaction Service | Account, Notification Services | Credit receiver and log transfer alerts. |
| `fraud.detected` | Transaction Service | Account, Notification Services | Block account after incorrect OTP and log alert. |
| `transaction.refunded` | Transaction Service | Notification Service | Log a refund alert. |
| `payment.completed` | Payment Service | Notification Service | Log successful payment. |
| `payment.failed` | Payment Service | Notification Service | Log failed payment. |

## Fraud detection state

Fraud Detection Service defaults are in `fraud-detection-service/src/main/resources/application.yaml`:

```yaml
fraud:
  max-transactions-per-minute: 5
  suspicious-amount-multiplier: 3
  max-balance-percentage: 0.90
```

Redis keys used by the fraud service:

- `fraud:velocity<accountNumber>`: 60-second transaction counter.
- `fraud:avg_amount:v2:<accountNumber>` and `fraud:avg_count:v2:<accountNumber>`: accepted-amount average and its sample count. The `v2` namespace starts a fresh baseline rather than reusing values from the previous defective calculation.

## Local development

Start the infrastructure:

```bash
docker compose up -d
```

Start MySQL separately and configure its databases/credentials, then run each Spring Boot app from its service directory (separate terminals):

```bash
./mvnw spring-boot:run
```

Run a service's tests from that service directory:

```bash
./mvnw test
```

The gateway runs on port `9999`. Its routes, downstream service URLs, and rate-limit settings are configured in `api-gateway/src/main/resources/application.yaml`.

## Important implementation notes

- Notification delivery currently means logging the full message in `NotificationConsumer`; it is not wired to email or SMS. OTPs are included in those messages, so do not expose production logs and avoid logging OTP values in a deployed system.
- The payment webhook controller currently passes the payload to the service without validating a webhook signature. Configure and enforce Razorpay signature verification before exposing the webhook in production.
- The project uses development-oriented local service URLs and database settings. Replace them with environment-specific configuration for deployment.
