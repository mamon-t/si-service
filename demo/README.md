# sis-service demo

Non-published workspace member that demonstrates the `sis-service` crate in a
real application. It is built as the `sis-service-demo` binary and is excluded
from crates.io publication.

## What it shows

- A `riker` actor system with consumer, processor and statistics actors.
- Rule evaluation through `sis_service::RulesEngine`.
- RabbitMQ consumption and publishing via `amqprs`.
- Configuration loading from files and `APP__*` environment variables.

## Configuration

The demo reads `/etc/my_rabbitmq_processor/*.conf` (optional) and environment
variables with the `APP__` prefix and `__` as the nesting separator:

```bash
export APP__RABBITMQ__URL="amqp://guest:guest@localhost:5672/"
export APP__RABBITMQ__CONSUME_QUEUE="test_queue"
export APP__RABBITMQ__PUBLISH_EXCHANGE=""
export APP__RABBITMQ__PUBLISH_ROUTING_KEY="results"
export APP__RABBITMQ__RULES_FILE="examples/integration_test/rules.yaml"
export APP__LOGGING__LEVEL="info"
```

## Run

From the repository root:

```bash
cargo run -p sis-service-demo
```

## Integration examples

Run from the `demo` directory so relative paths resolve:

```bash
cd demo
cargo run --example simple_integration   # rules engine + amqprs, self-contained
cargo run --example integration_test     # spawns the demo binary
cargo run --example full_test            # extended end-to-end scenario
```

`simple_integration` expects a local RabbitMQ on `localhost:5672` with the
default `guest` / `guest` credentials. `integration_test` and `full_test`
additionally use `rabbitmqadmin` inside a `rabbitmq` Docker container; see
`examples/integration_test/setup_rabbitmq.sh`.
