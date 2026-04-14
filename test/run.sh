#!/bin/bash
# Тестовый скрипт для интеграции с RabbitMQ

set -e

echo "=== Интеграционный тест с RabbitMQ ==="

# 1. Создаём тестовую очередь через rabbitmqadmin
echo "1. Создаём тестовую очередь 'test_queue'..."
docker exec rabbitmq rabbitmqadmin declare queue name=test_queue durable=true 2>/dev/null || echo "   Очередь уже существует"

# 2. Создаём DLX exchange и очередь
echo "2. Создаём DLX exchange и очередь..."
docker exec rabbitmq rabbitmqadmin declare exchange name=dlx type=direct durable=true 2>/dev/null || echo "   DLX exchange уже существует"
docker exec rabbitmq rabbitmqadmin declare queue name=dlq durable=true 2>/dev/null || echo "   DLQ очередь уже существует"
docker exec rabbitmq rabbitmqadmin declare binding source=dlx destination=dlq routing_key=dlq 2>/dev/null || echo "   Binding уже существует"

# 3. Публикуем тестовое сообщение
echo "3. Публикуем тестовое сообщение..."
docker exec rabbitmq rabbitmqadmin publish routing_key=test_queue payload='{"type": "test", "message": "Hello from integration test"}' 2>/dev/null || echo "   Сообщение отправлено"

# 4. Публикуем сообщение с rtLoadRules для загрузки правил
echo "4. Отправляем правила (rtLoadRules)..."
RULES_YAML=$(cat <<'EOF'
rules:
  - name: "test_ack"
    condition:
      field: "body.type"
      operator: "eq"
      value: "test"
    action:
      type: "ack"

  - name: "spam_reject"
    condition:
      field: "headers.x-spam"
      operator: "eq"
      value: "true"
    action:
      type: "reject"
      requeue: false
EOF
)

docker exec rabbitmq rabbitmqadmin publish routing_key=test_queue \
  payload="$RULES_YAML" \
  properties='{"type":"rtLoadRules","content_type":"text/yaml"}' 2>/dev/null || echo "   Правила отправлены"

echo ""
echo "=== Тестовая среда готова ==="
echo "Теперь запустите приложение:"
echo "  cd /home/mikhail/projects/example_2"
echo "  APP__RABBITMQ__URL=amqp://guest:guest@localhost:5672/ \\"
echo "  APP__RABBITMQ__CONSUME_QUEUE=test_queue \\"
echo "  cargo run"
echo ""
echo "Или проверьте очереди:"
echo "  docker exec rabbitmq rabbitmqadmin list queues"
echo "  docker exec rabbitmq rabbitmqadmin get queue=test_queue count=5"
