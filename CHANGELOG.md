# Changelog

All notable changes to this project are documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-19

### Added

- `DynamoDBLock::Client`, a Ruby port of AWS's DynamoDB Lock Client for Java 1.3.0: acquire (with a block or
  without), try_acquire, release, heartbeats in a background thread, takeover of expired locks, data stored with
  the lock, sort-key tables, `skip_blocking_wait`, reentrant locks, session monitors, `update_existing_lock_record`,
  `acquire_released_locks_consistently`, `hold_lock_on_service_unavailable`, scans and queries of the lock table.
- Works with `Aws::DynamoDB::Client` in its default plain-value mode and with `simple_attributes: false`.
- Tests against a moto DynamoDB server, including the real Java client side by side.

[0.1.0]: https://github.com/Abdulmoueed6Alvi/ruby-dynamodb-lock-client/releases/tag/v0.1.0
