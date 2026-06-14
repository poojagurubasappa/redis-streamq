# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-06-14

### Added

- Initial release.
- `Queue` producer: `add`, `addBulk`, delayed jobs, `getCounts` and per-state
  counts, `getDeadLetters`, `retryDeadLetter`, `drain`, and `close`.
- `Worker` consumer built on Redis Streams consumer groups with:
  - at-least-once delivery and explicit acknowledgement;
  - configurable concurrency;
  - retries with fixed or exponential backoff;
  - a dead-letter queue once attempts are exhausted;
  - stalled-job recovery via `XAUTOCLAIM`, bounded by `maxStalledCount`;
  - graceful shutdown that drains in-flight jobs;
  - a typed event emitter (`ready`, `active`, `completed`, `failed`,
    `dead-lettered`, `stalled`, `error`, `closed`).
- Flexible connection input: URL string, `ioredis` options, or an existing
  `ioredis` client (ownership respected).
- Ships ESM, CommonJS, and TypeScript declarations.

[Unreleased]: https://github.com/poojagurubasappa/redis-streamq/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/poojagurubasappa/redis-streamq/releases/tag/v0.1.0
