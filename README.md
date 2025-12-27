<<<<<<< HEAD
# KPO_Final
=======
# GoZon microservices (Orders + Payments)

Реализованы два микросервиса — **Orders Service** и **Payments Service** — с асинхронной обработкой оплаты заказов через брокер сообщений и гарантиями доставки.

---

## Архитектура

### Сервисы
- **API Gateway**  
  Reverse-proxy (YARP). Отвечает только за маршрутизацию HTTP-запросов.
- **Orders Service**  
  Создание заказов, получение списка и статуса заказов.  
  Использует **Transactional Outbox** для публикации задач на оплату и **Inbox** для обработки событий оплаты.
- **Payments Service**  
  Управление счётом пользователя (создание, пополнение, баланс).  
  Использует **Transactional Inbox + Outbox** и атомарное списание средств.
- **RabbitMQ**  
  Брокер сообщений с доставкой **at-least-once**.
- **PostgreSQL**  
  Отдельная база данных для каждого сервиса.

---

## Гарантии и паттерны

- Доставка сообщений: **at-least-once**
- Бизнес-семантика списания: **effectively exactly once**
- Паттерны:
  - Transactional Outbox — Orders Service
  - Transactional Inbox + Outbox — Payments Service
- Идемпотентность:
  - Inbox-таблицы с уникальными ключами
  - Защита от повторного списания по `order_id`
- Конкурентные операции по балансу:
  - атомарный SQL:
    ```sql
    UPDATE accounts
    SET balance = balance - :amount
    WHERE user_id = :userId AND balance >= :amount
    ```

---

## Как запустить

Из корня репозитория:

```bash
docker compose up -d --build
После запуска сервисы доступны по адресам:

Сервис	URL
API Gateway	http://localhost:8080
Orders Service (прямой доступ)	http://localhost:8081
Payments Service (прямой доступ)	http://localhost:8082
RabbitMQ UI	http://localhost:15672 (guest / guest)

Все клиентские запросы должны идти через API Gateway.

Аутентификация
Каждый запрос требует заголовок:
X-User-Id: <user_id>
В проекте user_id передаётся извне и используется как идентификатор пользователя.

Основные API (через Gateway)
Payments Service
Создать счёт

POST /payments/accounts
Body: { "initialBalance": 100 }
Пополнить счёт

POST /payments/accounts/deposit
Body: { "amount": 200 }
Посмотреть баланс

GET /payments/accounts/balance
Orders Service
Путь /orders/orders используется потому, что Gateway удаляет префикс /orders
перед проксированием запроса в Orders Service.

Создать заказ (асинхронно запускает оплату)

POST /orders/orders
Body: { "amount": 150, "description": "Набор" }
Список заказов пользователя

GET /orders/orders
Статус заказа

GET /orders/orders/{id}
Статусы заказа:

NEW — создан

FINISHED — оплата прошла успешно

CANCELLED — оплата не удалась

Пример проверки (PowerShell)
powershell
$u = "test_user_1"

# создать счёт
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/payments/accounts" `
  -Headers @{ "X-User-Id" = $u } `
  -Body (@{ initialBalance = 300 } | ConvertTo-Json) `
  -ContentType "application/json"

# создать заказ
$o = Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/orders" `
  -Headers @{ "X-User-Id" = $u } `
  -Body (@{ amount = 120; description = "Test order" } | ConvertTo-Json) `
  -ContentType "application/json"

# проверить баланс
Invoke-RestMethod -Method Get `
  -Uri "http://localhost:8080/payments/accounts/balance" `
  -Headers @{ "X-User-Id" = $u }
Swagger и Postman
Swagger UI доступен в каждом сервисе по /swagger

Postman-коллекция:

docs/GoZon.postman_collection.json
Переменные окружения
Сервис	Переменная	Значение по умолчанию
Orders	ORDERS_CONNECTION_STRING	Host=orders-db;Port=5432;Database=ordersdb;Username=postgres;Password=postgres;
Orders	RABBITMQ_HOST	rabbitmq
Payments	PAYMENTS_CONNECTION_STRING	Host=payments-db;Port=5432;Database=paymentsdb;Username=postgres;Password=postgres;
Payments	RABBITMQ_HOST	rabbitmq
Gateway	ORDERS_BASE_URL	http://orders-service:8080
Gateway	PAYMENTS_BASE_URL	http://payments-service:8080

При запуске через docker compose все значения выставляются автоматически.
>>>>>>> 85dc9ed (Initial commit: GoZon microservices (Orders + Payments))
