# TODO / Findings

## High-contention mode: probe-driven sticky HC instead of the 5-batch countdown

On the TPC-C SER cluster workload almost every transaction is re-executed deterministically at
global commit (a permanent stale/high-contention cascade), so running full local OCC for every
transaction just burns CPU that the single global-commit/re-execution thread needs. The
high-contention path now avoids that:

- `GlobalLogManager.NextHiContentionMode(current, valid, stale, conflicted)` — pure, unit-testable.
  Enter HC when `valid < stale + conflicted` at a global commit; exit only when a probe sample
  (`>= HC_MIN_PROBE_SAMPLE`) mostly survives validation (`valid * 2 >= executed`).
- `GlobalLogManager.UseHighContentionPath()` — while in HC mode, route only 1-in-`HC_PROBE_EVERY`
  (= 32) transactions through full OCC as probes; the rest take the cheap probe path.
- `QueryHandler` calls `OCCExecuteSingle(query, _logManager.UseHighContentionPath())`.

This replaces the old unconditional 5-batch countdown exit (~50% duty cycle of wasted full-OCC).

Code: `src/DB-Server/MinervaLog/LogManager.cs`, `src/DB-Server/Interface/QueryHandler.cs`
(commits `4886451`, `d767447`).
