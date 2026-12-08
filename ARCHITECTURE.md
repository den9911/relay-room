# Relay Room architecture — structural migration (8 Dec 2026)

This architecture migration now has two stages: the move-only module split and extraction of the application-owned persistence port. Full transport separation remains future work. Tracked in [Plan architecture migration](https://github.com/den9911/plan/blob/main/docs/architecture-migration-fsd-hexagonal.ru.md).

## Current ownership

| Physical file | Rust module | Responsibility |
| --- | --- | --- |
| `src/domain/model.rs` | `crate::model` | Serializable cards, requests, snapshots, revisions, command validation, domain mutation rules |
| `src/application/ports.rs` | `crate::ports` | Persistence capability, save outcome semantics and health response contract (no SQLite dependency) |
| `src/application/room.rs` | `crate::room` | Per-room command actor, save/ACK coordination, retries, broadcast and snapshots |
| `src/infrastructure/storage.rs` | `crate::storage` | SQLite connection, durable writes, error mapping, bounded background queue, storage diagnostics |
| `src/infrastructure/startup.rs` | `crate::startup` | Filesystem and local socket readiness probes |
| `src/main.rs` | composition root + HTTP/WebSocket adapter | Listener, routes, websocket serialization, room registry, wiring `Arc<dyn Persistence>` |

Existing `crate::model`, `crate::ports`, `crate::room`, `crate::storage` and `crate::startup` paths are deliberately wired via `#[path]` in `main.rs`. This keeps all callers and tests stable while moving real files. No protocol, SQL schema, authentication, browser assets, or persistence format was changed.

## Remaining architecture work (not yet implemented)

- **DIP completed for persistence:** `Persistence`, `SaveFuture`, `SaveError` and `StorageStatus` now live in `application/ports.rs`. Both `application/room.rs` and the SQLite implementation depend on the application-owned port; the room actor has no infrastructure import. Existing ACK/retry/error semantics have explicit mock-adapter regression coverage.
- **Transport boundary:** WebSocket handlers and room registry still share `main.rs`. After the persistence port is isolated, extract transport under `interfaces/` with app composition kept in `main` only if a concrete tested boundary is justified.
- **Proof:** Maintain existing error codes, ACK/revision ordering, replay/idempotence, delayed/failed/uncertain SQLite write behavior, REST/WS paths and rooms across process restart. Avoid speculative trait hierarchies.

## Validation gate

GitHub Actions `.github/workflows/ci.yml`: `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test`, `cargo build --release` on Linux/Windows/macOS; Python diagnostics, restore, quality and resilience on Linux. Each structural or port-extraction commit is accepted only after its own actual CI run succeeds; before that, status = **published, CI pending**.
