# Project Context: BG-P2C L7 HTTP Proxy Benchmark (Go Extension)

## 1. Objective & Scope

This repository is the **real-systems L7 validation extension** of the _Bandit-Guided Power-of-$d$-Choices (BG-P2C)_ discrete-event simulation (DES) study.

We build a minimal, reproducible **3-binary Go HTTP testbed** (`worker`, `proxy`, `loadgen`) to test whether BG-P2C's **Regime B (sojourn-only, passive)** gains over `UniformP2C` and `PeakEWMAP2C` survive real production mechanics:

- Real TCP connection pooling (`http.Transport`), HTTP serialization, Go GC pauses, and OS scheduling jitter.
- Concurrent goroutine contention on the proxy hot path (`Pick` vs. `Observe`).
- End-to-end RTT noise, client timeouts, and mixed endpoint costs.

**Core Engineering Pitch:** Unlike Prequal (which requires out-of-band probing and backend ORCA cooperation), BG-P2C (Regime B) uses the exact same passive signals as Peak EWMA (observed RTT + local in-flight count) while eliminating Peak EWMA's uniform Stage 1 collision cliff and heavy-tail feedback poisoning.

---

## 2. Time Scaling & DES Calibration Targets

To keep proxy and loadgen CPU under 10% on a single machine while putting backends under genuine $\rho \in [0.80, 0.92]$ queueing pressure, map **1 DES virtual time unit = 20 ms** wall-clock time (`UNIT_MS = 20`, configurable):

- At $N = 10, \rho = 0.80$, $5\times$ skew ($[0.2]\times 3 + [1.0]\times 7$, $\lambda = 6.08$): **$304$ RPS**, $20\text{ ms}$ mean fast service time, $100\text{ ms}$ mean slow service time ($200\text{ ms}$ at $10\times$ skew).
- $10{,}000$ requests complete in $\sim 33\text{ s}$.

### Reference DES Numbers ($N=10, d=2$, 1 unit = 20 ms)

| Scenario | Policy | DES Mean (units) | DES p99 (units) |
| :--- | :--- | :---: | :---: |
| Static $5\times$ Skew ($\rho=0.80$, Exp) | `UniformP2C` | $4.85$ ($4.66\pm0.10$) | $44.17\pm1.45$ |
| Static $5\times$ Skew ($\rho=0.80$, Exp) | `PeakEWMAP2C` | $3.63\pm0.06$ | $28.33\pm0.86$ |
| Static $5\times$ Skew ($\rho=0.80$, Exp) | `BG-P2C (RegB D-UCB)` | $2.78\pm0.06$ | $10.74\pm0.26$ |
| Static $10\times$ Skew ($\rho=0.80$, Exp) | `UniformP2C` / `PeakEWMA` | unstable | $>1180$ |
| Static $10\times$ Skew ($\rho=0.80$, Exp) | `BG-P2C (RegB D-UCB)` | $2.64\pm0.13$ | $9.83\pm0.27$ |
| Pareto $\alpha=1.5$ ($5\times$ Skew, $\rho=0.80$) | `PeakEWMAP2C` | $166.64$ (Med $16.68$) | $1752.79$ (Med $388.03$) |
| Pareto $\alpha=1.5$ ($5\times$ Skew, $\rho=0.80$) | `BG-P2C (RegB SW-UCB)` | $8.01$ (Med $6.55$) | $93.69$ (Med $67.80$) |

---

## 3. Repository Layout & Tech Constraints

- **Language & Dependencies:** Go 1.24+ **standard library only** (`net/http`, `net/http/httptrace`, `math/rand/v2`, `sync`, `sync/atomic`, `encoding/csv`). Zero third-party frameworks or external queues.
- **Directory Structure:**
  - `cmd/worker/main.go`: Single binary hosting $N$ sequential HTTP listeners (`127.0.0.1:9000..9000+N-1`), each with one FIFO goroutine + buffered channel (`cap=4096`) and Go 1.24+ safe `time.NewTimer` mid-flight `REGIME_SHIFT` remaining-work rescaling (no CPU-burn loops).
  - `cmd/proxy/main.go`: L7 reverse proxy (`http.Transport` pooling, `Server-Timing: pick;dur=...`, strict Regime B default with opt-in `-regime A` ablation flag, configurable `-upstream-timeout` and `-timeout-policy=penalize|ignore`).
  - `cmd/loadgen/main.go`: Open-loop CRN trace replayer, `REGIME_SHIFT` controller (`POST /admin/rate`), and CSV telemetry writer.
  - `internal/policy/`: `Policy` interface, `UniformP2C`, `PeakEWMAP2C`, `BGP2C` (`D-UCB`, `SW-UCB`, `D-Point`, optional `RouteAware` keying on `r.URL.Path`).
  - `internal/trace/`: Seeded `Exp(1)`, Type-I Pareto, and Mixed-Route (`80% POST /fast` Exp(0.5) + `20% POST /heavy` Exp(3.0), $\mathbb{E}[S]=1.0, C_V^2=3.0$) trace generator.
  - `scripts/`: PowerShell sanity-check & benchmark orchestration scripts.

---

## 4. Observability, Timeouts, & Sanity Gates

1. **Strict Regime B Default:** `proxy` never inspects `X-Work-Units` or `X-Service-Ns` unless `-regime A` is explicitly passed for ablation. `Server-Timing` is strictly telemetry.
2. **Error Handling in `Observe()`:**
   - **Timeouts (`context.DeadlineExceeded` / `504`):** Under `-timeout-policy=penalize` (default), feed `timeoutDur / (qAtDispatch + 1)` as a penalty sample. Under `ignore`, skip estimator update. Default upstream timeout is `30s` on DES-calibration runs so legitimate Pareto tail jobs are not truncated.
   - **Fast-Fail Transport Errors (`ECONNREFUSED` / reset / `502`):** Always ignored in $\hat{s}_k$ to prevent sub-millisecond failures from blackholing traffic.
3. **Mandatory Milestone 1 Sanity Gates:**
   - Zero-jitter pacer: `p99(send_ns - scheduled_ns) < 2 ms`.
   - Socket reuse: `httptrace.ClientTrace{GotConn}` `Reused: true` $> 99\%$.
   - DES calibration: `UniformP2C` on static $5\times$ skew ($\rho=0.80$, Exp, `UNIT_MS=20`) normalized `mean_ms / UNIT_MS` and `p99_ms / UNIT_MS` within $\sim 5\%$ of DES ($4.85$ / $44.17$).
