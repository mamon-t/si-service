# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-08

### Changed

- `RulesEngine::from_json` now returns `Result<Self, serde_json::Error>` instead
  of panicking when the input is not valid JSON.

### Fixed

- `RabbitMqConfig::connection_string` adds the leading slash to non-root vhosts
  that omit it.
- `RabbitMqConnection::connect` passes the configured vhost to `amqprs`.

### Added

- Declarative rules engine with 20 comparison, string, collection and type operators.
- Compound conditions via `all` and `any`, including nested combinations.
- YAML and JSON rule loading through `RulesEngineBuilder`, `RulesEngine::from_yaml`
  and `RulesEngine::from_json`.
- Message model with AMQP properties, headers and JSON body access by dot-path.
- Actions: `ack`, `reject`, `requeue`, `drop`, `publish` / `republish` with
  header, body and property modifications.
- Per-rule rate limiting with optional grouping key.
- RabbitMQ integration built on `amqprs`: connection, consumer, publisher and
  dead-letter handling.
- High-level `RoutingService` and `ServiceConfig` for end-to-end setups.
- Feature flags: `rabbitmq`, `yaml`, `json` and `minimal`.
- English and Russian documentation, examples and a demo workspace application.

[Unreleased]: https://github.com/mamon-t/si-service/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/mamon-t/si-service/releases/tag/v0.1.0
