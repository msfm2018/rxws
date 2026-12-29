# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.0.0] - 2026-12-29

### Added
- Unified package architecture for Dart VM, Dart CLI/server, Flutter native, and web targets.
- Native and browser WebSocket implementations behind a shared `WsClient` API.
- Graceful close-handshake coverage, including close status codes and UTF-8 reasons.
- Expanded smoke tests for reconnection races, connection replacement, heartbeat, protocol parsing, and connection failures.

### Changed
- Removed the Flutter SDK from the published package's runtime and development dependencies so pure Dart applications can consume `rxws`.
- Replaced Flutter-specific root analysis configuration with Dart lints.
- Standardized `WsClient.closeWithCode` validation across native and web platforms: code `1000` or `3000–4999`, with a UTF-8 reason limit of 123 bytes.
- Improved native connection lifecycle handling, reconnect cancellation, stale-connection isolation, and close-handshake behavior.
- Updated package documentation and the example application for the Dart/Flutter dual-platform architecture.

### Compatibility notes
- This is a major release. Review the migration notes in [README.md](README.md) before upgrading from 1.x.
- Browser WebSocket restrictions still apply: arbitrary handshake headers and application-controlled Ping/Pong frames are not available through the browser API.

## [1.1.3] - 2026-11-14

### Fixed
- **Web platform**: Added application-level heartbeat (`{"type":"ping"}` / `{"type":"pong"}`) to prevent idle disconnects caused by proxy/load-balancer timeouts.
- **Native platforms (Android / iOS / Desktop)**: Fixed race condition where calling `close()` could still trigger automatic reconnection.
- **Native platforms**: Increased pong timeout from 5s to 12s to reduce false-positive reconnects on high-latency or unstable networks.
- **Native platforms**: Adjusted heartbeat interval from 10s to 25s for better balance between keepalive and battery/network usage.
- Improved resource cleanup of heartbeat and pong-timeout timers on both platforms.
- Prevented recursive reconnect loops when exceptions occur during reconnection.

### Changed
- Heartbeat is now started automatically after a successful connection on both Web and native platforms.
- `_isManualClose` is now consistently used on native side to distinguish user-initiated close from unexpected disconnects.
- Exponential backoff delay is now clamped between 1s and 30s.

### Improved
- Better handling of dead connections detection across Web, Android, iOS and Desktop.
- More robust behavior when the connection is behind reverse proxies or load balancers.

## [1.1.2] - 2026-06-03

### Fixed
- Fixed empty "fixed" section in changelog.
- Minor documentation and formatting improvements.

### Changed
- Updated changelog format and structure.

## [1.1.1] - 2026-06-03

### Added
- Comprehensive English documentation for Dart source files.
- Enhanced README with API references, examples, troubleshooting, and platform notes.
- Improved inline API documentation and real-world usage examples.

### Improved
- Documentation quality across all platform implementations.
- Error handling, connection state management, heartbeat, backpressure, and binary message documentation.

### Changed
- Removed Chinese comments and replaced them with English documentation.
- Enhanced code example quality and clarity.

## [1.1.0] - 2026-05-22

### Added
- Full Web platform support using `package:web`.
- Cross-platform WebSocket client architecture (IO + Web).
- Unified abstract interface `WsClient` for all platforms.
- `WsClientWeb` implementation for browser environments.
- Conditional imports for platform-specific code selection.

### Improved
- Optimized project structure for multi-platform publishing.
- Enhanced connection state management across platforms.
- Stream-based API consistency.

## [1.0.1] - 2026-05-20

### Fixed
- Fixed demo code and minor documentation issues.

## [1.0.0] - 2026-05-20

### Added
- TLS connections via `SecureSocket`.
- WebSocket frame parsing and building, including masking.
- Fragmentation support.
- Automatic Ping/Pong heartbeat and timeout detection.
- Exponential backoff reconnection.
- Cross-platform IO and browser implementations.
- Stream-based API and backpressure support.

## Upgrade Guide

### From 1.x to 2.0

- Update the dependency constraint to `rxws: ^2.0.0`.
- Pure Dart applications no longer need Flutter installed to resolve this package.
- Review the close-code validation and browser limitations documented in README.md.

### From 1.0.x to 1.1.x

No breaking changes. The API remained backward compatible.

## License

This project is licensed under the [MIT License](LICENSE).
