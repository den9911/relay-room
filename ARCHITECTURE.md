# Relay Room architecture — structural migration (8 Dec 2026)

This is the **first move-only step**, not a claim that Hexagonal Architecture is complete. Tracked in [Plan architecture migration](https://github.com/den9911/plan/blob/main/docs/architecture-migration-fsd-hexagonal.ru.md).

## Current ownership

| Physical file | Rust module | Responsibility |
| --- | --- | --- |
| `src/domain/model.rs` | `crate::model` | Serializable cards, requests, snapshots, revisions, command validation, domain mutation rules |
| `src/application/room.rs` | `crate::room` | Per-room command actor, save/ACK coordination, retries, broadcast and snapshots |
| `src/infrastructure/storage.rs` | `crate::storage` | SQLite connection, durable writes, error mapping, bounded background queue, storage diagnostics |
| `src/infrastructure/startup.rs` | `crate::startup` | Filesystem and local socket readiness probes |
| `src/main.rs` | composition root + HTTP/WebSocket adapter | Listener, routes, websocket serialization, room registry, wiring `Arc<dyn Persistence>` |

Existing `crate::model`, `crate::room`, `crate::storage` and `crate::startup` paths are deliberately preserved via `#[path]` in `main.rs`. This keeps all callers and tests stable while moving real files. No protocol, SQL schema, authentication, browser assets, or persistence format was changed.

## Remaining architecture work (not yet implemented)

- **DIP:** `Persistence`, `SaveFuture`, `SaveError` and `StorageStatus` still live in `infrastructure/storage.rs` and are referenced by `application/room.rs`. Move the stable port and its error contract into `application/ports.rs`, make SQLite implement it; verify retry semantics and diagnostics first. Do not claim the application layer is independent yet.
- **Transport boundary:** WebSocket handlers and room registry still share `main.rs`. After the persistence port is isolated, extract transport under `interfaces/` with app composition kept in `main` only if a concrete tested boundary is justified.
- **Proof:** Maintain existing error codes, ACK/revision ordering, replay/idempotence, delayed/failed/uncertain SQLite write behavior, REST/WS paths and rooms across process restart. Avoid speculative trait hierarchies.

## Validation gate

GitHub Actions `.github/workflows/ci.yml`: `cargo fmt --all --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test`, `cargo build --release` on Linux/Windows/macOS; Python diagnostics, restore, quality and resilience on Linux. A move-only commit is accepted only after the actual run succeeds; before that, status = **published, CI pending**.
