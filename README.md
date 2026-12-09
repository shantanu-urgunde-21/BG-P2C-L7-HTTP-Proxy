# BG-P2C L7 HTTP Proxy Benchmark (Go Extension)

Real-systems Go 1.24+ standard-library-only 3-binary L7 HTTP testbed (`worker`, `proxy`, `loadgen`) validating **Bandit-Guided Power-of-$d$-Choices (BG-P2C)** under strict passive Regime B observability (`observed RTT + local InFlight`).

## Components

- `cmd/worker`: Single binary hosting $N$ sequential HTTP listeners (`127.0.0.1:19000..19000+N-1`), each backed by an independent single-worker FIFO goroutine + buffered channel (`cap=4096`) and Go 1.24+ `time.NewTimer` mid-flight `REGIME_SHIFT` remaining-work rescaling (no CPU-burn loops).
- `cmd/proxy`: L7 reverse proxy with pooled `http.Transport` (`MaxIdleConns: 1024`, `MaxIdleConnsPerHost: 256`), `httptrace` reuse tracking, `Server-Timing: pick;dur=...`, strict Regime B default (plus opt-in `-regime A`), `-upstream-timeout 30s`, and `-timeout-policy=penalize|ignore` (ignoring fast-fail transport errors).
- `cmd/loadgen`: Open-loop CRN trace replayer (`exp`, `pareto`, `mixed`), `REGIME_SHIFT` controller (`POST /admin/rate`), and CSV telemetry writer.
- `internal/policy`: Lock-free `UniformP2C`, `PeakEWMAP2C`, and `BGP2C` (`D-UCB`, `SW-UCB`, `D-Point`, optional `-route-aware` keying on `r.URL.Path`) using `atomic.Pointer` snapshots.
- `internal/trace`: Deterministic 3-stream PCG trace generator (`Exp(1)`, Type-I Pareto, and `80% POST /fast` Exp(0.5) + `20% POST /heavy` Exp(3.0) with $\mathbb{E}[S]=1.0, C_V^2=3.0$).
- `scripts/`: `sanity_check.ps1`, `run_benchmarks.ps1`, and `analyze_results.py`.

---

## Milestone 1 Sanity Gates & Hot-Path Overhead

### Pre-Benchmark Sanity Checks (`15,000` jobs, `UNIT_MS=20`, `UniformP2C`, $5\times$ skew, $\lambda=6.08$, seed `0`)
- **Open-loop pacer jitter:** `p50 = 0.274 ms`, `p99 = 1.671 ms` (`< 2.0 ms` gate). *(On 6,000-job Windows runs, `p50` stays `0.28–0.35 ms` while occasional 1% OS thread scheduling jitter reaches `3–6 ms` = `0.15–0.30` virtual units).*
- **Proxy-to-worker TCP reuse:** **`99.41%` (`14,912 / 15,000`)** (`> 99%` gate). *(The fixed ~85-socket startup pool yields `~98.5%` over 6,000-job runs and drops only during unstable `skew10x`/`pareto15` queue backlogs).*
- **DES-to-HTTP calibration:** `mean = 4.993` units (`99.85 ms`, $+2.95\%$ vs. DES `4.85`) and `p99 = 44.476` units (`889.52 ms`, $+0.69\%$ vs. DES `44.17`), with `0` timeouts and `0` errors.

### Hot-Path `Pick()` Overhead (`go test -bench=BenchmarkPick -benchmem ./internal/policy`)

| Policy | $N=10$ (ns/op) | $N=50$ (ns/op) | Heap Allocations |
| :--- | :---: | :---: | :---: |
| `UniformP2C` | `57.12` | `46.43` | `0 B/op`, `0 allocs/op` |
| `PeakEWMAP2C` | `81.64` | `59.94` | `0 B/op`, `0 allocs/op` |
| `BG-P2C` | `92.20` | `182.9` | `0 B/op`, `0 allocs/op` |

---

## 5-Scenario L7 HTTP Benchmark Results (3 CRN Seeds, $N=10, d=2$, `UNIT_MS=20`)

All 66 sequential HTTP runs (~432,000 requests) completed with **0 timeouts** and **0 errors**.

![L7 HTTP Benchmark Summary](docs/l7_benchmark_summary.png)

### 1. Static $5\times$ and $10\times$ Skew ($\rho = 0.80$, Exp)
| Policy | $5\times$ Mean | $5\times$ p99 | $10\times$ Mean | $10\times$ p99 | $10\times$ Slow Share |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `UniformP2C` | $4.88\pm0.14$ | $42.33\pm1.22$ | $21.61\pm4.61$ | $414.76\pm95.27$ | $0.069$ |
| `PeakEWMAP2C` | $3.98\pm0.26$ | $33.48\pm3.62$ | $18.70\pm5.08$ | $331.51\pm93.29$ | $0.068$ |
| **`BG-P2C (RegB D-UCB)`** | **$2.95\pm0.02$** | **$11.25\pm0.16$** | **$2.82\pm0.13$** | **$10.47\pm0.91$** | **$0.005$** |
| `BG-P2C (RegB SW-UCB)` | $3.36\pm0.66$ | $14.99\pm5.98$ | — | — | — |
| `BG-P2C (RegA D-UCB)` | $3.10\pm0.09$ | $11.89\pm0.85$ | — | — | — |

Real L7 TCP/HTTP mechanics confirm DES predictions: `BG-P2C (RegB D-UCB)` cuts $5\times$ skew p99 by $3.76\times$ vs. `UniformP2C` and $2.98\times$ vs. `PeakEWMAP2C`, and prevents the Proposition 1 collision collapse at $10\times$ skew ($10.47$ vs. $414.76$ / $331.51$ p99).

### 2. Non-Stationary Degradation & Recovery (`t=350` degrade `0..2` to `0.2`, `t=850` restore `1.0`, $\lambda=6.0$)
| Policy | Mean (units) | p95 (units) | p99 (units) | `RecTime` (units) |
| :--- | :---: | :---: | :---: | :---: |
| `UniformP2C` | $2.70\pm0.10$ | $7.07$ | $32.42\pm3.47$ | $24.3\pm2.5$ |
| `PeakEWMAP2C` | $2.48\pm0.01$ | $7.22$ | $19.07\pm1.35$ | $26.2\pm5.6$ |
| `BG-P2C (D-Point)` | $2.21\pm0.06$ | $6.17$ | $9.68\pm0.31$ | $168.6\pm152.2$ |
| `BG-P2C (D-UCB)` | $2.24\pm0.09$ | $6.18$ | $10.11\pm0.78$ | $287.1\pm328.7$ |
| **`BG-P2C (SW-UCB)`** | $2.36\pm0.20$ | $6.70$ | **$10.49\pm0.68$** | **$64.2\pm22.3$** |

### 3. Heavy-Tailed Pareto ($\alpha = 1.5$, $5\times$ skew, $\rho=0.80$)
| Policy | Mean (units) | p95 (units) | p99 (units) | Slow Share |
| :--- | :---: | :---: | :---: | :---: |
| `UniformP2C` | $15.51\pm9.32$ | $90.23$ | $151.96\pm95.77$ | $0.117$ |
| `PeakEWMAP2C` | $30.83\pm23.30$ | $250.50$ | $307.29\pm245.12$ | $0.112$ |
| `BG-P2C (RegB D-UCB)` | $9.76\pm5.53$ | $30.05$ | $148.08\pm143.38$ | $0.064$ |
| **`BG-P2C (RegB SW-UCB)`** | **$8.96\pm4.68$** | **$27.47$** | **$84.14\pm49.57$** | $0.071$ |

### 4. Mixed Endpoint Costs (`80% POST /fast` Exp(0.5) + `20% POST /heavy` Exp(3.0), $C_V^2=3.0$)
| Policy | Mean (units) | p99 (units) | `/fast` p99 | `/heavy` p99 |
| :--- | :---: | :---: | :---: | :---: |
| `UniformP2C` | $7.63\pm0.69$ | $81.95\pm8.92$ | $75.73$ | $86.48$ |
| `PeakEWMAP2C` | $6.38\pm0.59$ | $59.61\pm5.04$ | $58.13$ | $68.62$ |
| `BG-P2C (Global D-UCB)` | $4.78\pm0.54$ | $24.31\pm3.64$ | $21.32$ | $31.42$ |
| **`BG-P2C (Route-Aware D-UCB)`** | **$3.92\pm0.07$** | **$20.29\pm1.15$** | **$18.38$** | **$24.57$** |
| `BG-P2C (Route-Aware SW-UCB)` | $4.32\pm0.58$ | $38.06\pm27.67$ | $42.58$ | $37.76$ |

Keying per-route Regime B estimators $\hat{\mu}_{k,r}$ on `r.URL.Path` removes cross-route variance noise, cutting mean sojourn by $18\%$ and p99 by $17\%$ over global `BG-P2C` ($2.94\times$ below `PeakEWMAP2C` and $4.04\times$ below `UniformP2C`).

---

## Reproduction

```powershell
# Unit tests & benchmarks
go test -v ./...
go test -bench=BenchmarkPick -benchmem ./internal/policy

# Milestone 1 sanity gates
powershell -ExecutionPolicy Bypass -File .\scripts\sanity_check.ps1

# Full 5-scenario L7 benchmark suite + summary figure
powershell -ExecutionPolicy Bypass -File .\scripts\run_benchmarks.ps1 -Scenario all -Seeds 3
python .\scripts\analyze_results.py
```
