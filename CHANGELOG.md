# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added

- Implements `h3::quic::SendStream::poll_stopped` from
  [hyperium/h3#404](https://github.com/hyperium/h3/pull/404). A peer
  `STOP_SENDING` is reported as `Ok(Some(code))` even while no write is
  pending, so a handler can cancel work before producing a response.
  `Ok(None)` is returned after a local reset, or once a finish has been
  accepted by quiche, which can be before the peer acknowledges all data. `h3` comes from the #404 commit
  through `[patch.crates-io]` until it is released.

### Changed

- Depends on `h3` 0.0.9 instead of 0.0.8. The `h3::quic` traits this crate
  implements come from `h3`, so callers must use `h3` 0.0.9 too.

## 0.0.4

### Fixed

- Fixed the concurrent-request tail stall from issue
  [#10](https://github.com/youyuanwu/quiche-h3/issues/10). Final response data
  and its FIN are now coalesced so quiche cannot discard a standalone FIN and
  strand the last in-flight requests.
- Fixed a streaming deadlock where a fully sendable write held for FIN
  coalescing could remain buffered after the command stream became quiescent.
  Quiescent held writes are now flushed without FIN, allowing bidirectional
  streaming to make progress while keeping the stream open.