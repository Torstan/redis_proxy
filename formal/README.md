# Formal Verification (`formal/`)

Lightweight, zero-production-diff TLA+ state-machine verification for `redis_proxy`'s cooperative coroutine core (`ClientSession`, `BackendChannel`, `BackendPool`, `CoroutineSignal`), decoupled from the offline `make test` gate (see [D013](../DECISIONS.md#d013-仅在协程状态机层保留轻量-tla-形式化验证)).

## What Is Verified

[`tla/ProxySessionChannel.tla`](tla/ProxySessionChannel.tla) exhaustively checks **8 safety invariants** and **2 liveness properties** across 3 bounded configurations (`Core`, `MultiChannel`, `MultiSession`):

- **Safety**: strict client reply FIFO, single-channel affinity, `queued_commands_` conservation, Redis wire-stream alignment, D011 direct-write fast-path exclusion & `client_out_bytes_` conservation, no dangling `ReplySink*` after `finishLoop()`, complete drain delivery, and no spurious idle `read_timeout_ms` teardown (`Inv_NoSpuriousIdleTimeout`).
- **Liveness**: every draining/aborted session eventually finishes both loops; every channel with `stop_requested_` eventually reaches `Stopped`.
- **Negative checks (`--mutate`)**: reproduces the historical `BackendChannel::readerLoop` idle `read_timeout_ms` defect (`FixIdleReadTimeout = FALSE`, fixed in commit `e0b1832`) plus 3 injected defects (dropped D011 guard, omitted `pending_queue_` detach, lost `reader_done_` wakeup).

## Usage

Requires Java 21 (`java` on `PATH` or `JAVA_BIN=...`) and `tla2tools.jar` v1.8.0 at `formal/.cache/tla2tools-v1.8.0.jar` (or set `TLA2TOOLS_JAR=/path/to/tla2tools.jar`). No Docker required.

```bash
make verify-formal         # Exhaustive TLC verification (3 configs)
make verify-formal-mutate  # Defect reproduction & mutation negative checks (4 checks)
```

## Limits

TLC checks finite bounded configurations (`Sessions`, `Channels`, `MaxCmdsPerSession`, `MaxOutputItems`, `MaxReconnects`) of the cooperative coroutine protocol; it does not verify OS TCP behavior, `libco` assembly switching, or pure parser/buffer/config code (which belong to unit tests, sanitizers, and fuzzing).
