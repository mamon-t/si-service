#!/bin/bash
# Подготовка RabbitMQ для интеграционного теста
# Создаёт очереди, exchange и binding'и

set -e

RABBIT_CONTAINER="${RABBIT_CONTAINER:-rabbitmq}"

echo "=== Подготовка RabbitMQ для интеграционного теста ==="

# Основные очереди
echo "1. Создаём очередь test_integration (для получения сообщений)..."
docker exec "$RABBIT_CONTAINER" rabbitmqadmin declare queue \
  name=test_integration durable=true arguments='{"x-dead-letter-exchange":"dlx","x-dead-letter-routing-key":"dlq"}' 2>/dev/null \
  && echo "   ✓ test_integration создана" || echo "   ✓ test_integration уже существует"

echo "2. Создаём очередь results (для опубликованных сообщений)..."
docker exec "$RABBIT_CONTAINER" rabbitmqadmin declare queue \
  name=results durable=true 2>/dev/null \
  && echo "   ✓ results создана" || echo "   ✓ results уже существует"

echo "3. Создаём очередь orders.processed..."
docker exec "$RABBIT_CONTAINER" rabbitmqadmin declare queue \
  name=orders.processed durable=true 2>/dev/null \
  && echo "   ✓ orders.processed создана" || echo "   ✓ orders.processed уже существует"

# DLX инфраструктура
echo "4. Создаём DLX exchange..."
docker exec "$RABBIT_CONTAINER" rabbitmqadmin declare exchange \
  name=dlx type=direct durable=true 2>/dev/null \
  && echo "   ✓ dlx создан" || echo "   ✓ dlx уже существует"

echo "5. Создаём очередь dlq (dead letter queue)..."
docker exec "$RABBIT_CONTAINER" rabbitmqadmin declare queue \
  name=dlq durable=true 2>/dev/null \
  && echo "   ✓ dlq создана" || echo "   ✓ dlq уже существует"

echo "6. Binding: dlx → dlq..."
docker exec "$RABBIT_CONTAINER" rabbitmqadmin declare binding \
  source=dlx destination=dlq routing_key=dlq 2>/dev/null \
  && echo "   ✓ binding создан" || echo "   ✓ binding уже существует"

echo ""
echo "=== Готово! ==="
echo ""
echo "Для запуска теста:"
echo "  cd /home/mikhail/projects/example_2"
echo "  cargo run --example integration_test"
echo ""
echo "Или вручную:"
echo "  cargo run -- --config examples/integration_test/config.yaml"
echo ""
echo "Для проверки результатов:"
echo "  docker exec rabbitmq rabbitmqadmin get queue=orders.processed count=5"
echo "  docker exec rabbitmq rabbitmqadmin get queue=dlq count=5"
echo "  docker exec rabbitmq rabbitmqadmin get queue=results count=5"
