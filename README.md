# Bandit-Guided Power-of-d-Choices (BG-P2C)

**Adaptive L7 load balancing for heterogeneous, time-varying backend pools using only passive proxy signals (`observed RTT` + local `InFlight`).**

This repository provides a Go 1.24+ L7 HTTP reverse proxy, FIFO multi-port backend worker pool, and open-loop Common Random Numbers (CRN) benchmark harness built to test whether the discrete-event simulation (DES) findings from the companion technical study ([`Bandit-Guided-Power-of-d-Choices`](https://github.com/shantanu-urgunde-21/Bandit-Guided-Power-of-d-Choices)) hold under real TCP sockets and HTTP framing.

---

## Overview & Observed Regimes

Separating **slow-timescale capacity estimation** from **fast-timescale queue balancing** addresses several failure regimes observed in standard L7 load balancers without backend cooperation or out-of-band probing:

| Observed Failure Regime | Mechanism in Existing Policies | BG-P2C Mechanism | Observed Difference (DES & L7 HTTP) |
| :--- | :--- | :--- | :--- |
| **1. Multi-node slow-set trapping** (`Uniform P2C`, `Peak EWMA`) | Uniform $d=2$ probing hits slow pairs at rate $\binom{M_{\text{slow}}}{2}/\binom{N}{2}$, overloading slow nodes once $\lambda P_{\text{coll}} \ge \mu_{\text{slow}}^{\text{tot}}$. | Stage 1 samples candidates proportional to learned capacity $\tilde{\mu}_k(t)$ with exploration floor $\gamma$, reducing slow-pair collisions. | At $10\times$ skew, p99 stays at **$9.83$** (DES) and **$10.47$** (HTTP) while `Uniform` & `Peak EWMA` grow to **$331$–$1224$**. |
| **2. Heavy-tail feedback poisoning** (`Peak EWMA`) | Asymmetric latency EWMA jumps immediately on an elephant job, temporarily diverting traffic away from fast servers into slow queues. | Passive Regime B proxy $\tilde{X}_{k,n} = \frac{\text{RTT}}{Q_k(t_{\text{arr}})+1}$ averages service durations before inverting once ($\hat{\mu}_k = 1/\hat{s}_k$). | Under Pareto $\alpha=1.5$, HTTP p99 drops **$3.7\times$** vs. `Peak EWMA` (**$84.14$** mean, **$103.01$** med vs. **$307.29$** mean, **$347.13$** med), preserving **$96.44\%$** TCP reuse. |
| **3. Abrupt degradation & recovery** (`D-Point`, stationary bandits) | Exponential discounting retains stale slow-server history; starving slow servers leaves their estimates outdated after recovery. | Sliding-window tracking (`SW-UCB`) evicts expired slow samples while multiplicative UCB ($\propto \hat{\mu}_k$) boosts under-sampled nodes. | Recovery time drops **$3.2\times$–$8.8\times$** vs. discounted estimators (**$62.3$** vs. **$197.0$–$548.7$** DES; **$64.2$** vs. **$168.6$–$287.1$** HTTP) at **$10.49$** HTTP p99 (`Uniform`: **$24.3$** HTTP, `32.42` p99). |
| **4. Delay-induced herding** (`Pure Bandit` / open-loop) | Deterministic routing concentrates arrivals onto one server during completion lag $\Delta$, causing queue oscillations. | Stage 2 probes live $Q_k(t)$ on the $d$ candidates and routes via $\arg\min \frac{Q_k(t)+1}{\hat{\mu}_k(t)}$ using point estimates. | Avoids herding instability (`PureBandit` DES p99 **$6781.78$**) while staying near **$10$**–**$11$** p99 across static/shifted runs. |
| **5. Mixed endpoint costs & hot-path cost** (L7 routing) | Single per-host latency averages conflate fast and heavy routes; out-of-band probing (`Prequal`) requires backend cooperation. | Keying `D-UCB` per URL path (`r.URL.Path`) separates route costs passively; lock-free `atomic.Pointer` snapshots keep `Pick()` allocation-free. | Mixed-route HTTP p99 drops **$2.9\times$** vs. `Peak EWMA` (**$20.29$** vs. **$59.61$**); `Pick()` takes **$92.2$–$182.9\text{ ns/op}$** (`0 allocs`). |

---

## Theoretical Context

The companion discrete-event simulation and mean-field study ([`Bandit-Guided-Power-of-d-Choices`](https://github.com/shantanu-urgunde-21/Bandit-Guided-Power-of-d-Choices)) establishes two analytical properties tested here over real TCP sockets and Go HTTP framing:
- **Slow-Set Collision Instability (Proposition 1):** Uniform $d=2$ probing (`UniformP2C` and `PeakEWMAP2C`) becomes unstable whenever $\lambda P_{\text{coll}}(\gamma) \ge \mu_{\text{slow}}^{\text{tot}}$—reproduced in `skew10x` (`414.76` / `331.51` p99 vs. `10.47` for `BG-P2C RegB`).
- **Mean-Field Fluid Limit (Proposition 2):** At $N \to \infty$ ($5\times$ skew, $\rho=0.80$), `UniformP2C` degrades upward toward `53.54` p99 as without-replacement protection vanishes, while capacity-weighted probing converges downward to `8.85` (`8.96` with $\gamma=0.05$). In this L7 testbed ($N=10$), `BG-P2C (RegB D-UCB)` holds `11.25` p99 under real HTTP/TCP overhead. Effects beyond the $M/M/1$ fluid ODEs—finite-sample estimator variance, heavy-tailed Pareto workloads ($\alpha = 1.5$), mixed `/fast` + `/heavy` route variance, and socket reuse—are evaluated directly below.

---

## How BG-P2C Works (Strict Passive Regime B)

BG-P2C operates purely inside the proxy (`stdlib` Go `net/http` + `sync/atomic`, zero external dependencies):

1. **Passive Capacity Estimation (Invert-Once Rule):** Upon HTTP response completion (after body drain), strip queueing delay using the dispatch-time queue depth $Q_k(t_{\text{arr}})$:
   $$\tilde{X}_{k,n} = \frac{\text{RTT}_{k,n}}{Q_k(t_{\text{arr}}) + 1}, \qquad \hat{\mu}_k(t) = \frac{1}{\hat{s}_k(t)}$$
   where $\hat{s}_k(t)$ is tracked via exponential discounting (`D-UCB`, best for stationary and mixed-route pools) or a finite departure window (`SW-UCB`, best for abrupt shifts and infinite-variance heavy tails).
   - **Per-Route Estimator Rule:** Route-keyed deployments (`-route-aware`) should use **`D-UCB`** rather than `SW-UCB`. Splitting a fixed departure window across low-traffic routes (`/heavy` at 20% share) causes window starvation (`Route SW-UCB` p99 $38.06\pm27.67$ vs. `Route D-UCB` $20.29\pm1.15$).
   - **Timeouts & Fast-Fails:** Upstream timeouts (`504` / `DeadlineExceeded`) penalize $\hat{s}_k$ via `timeout / (qAtDispatch + 1)`; fast-fail transport errors (`ECONNREFUSED` / reset) are ignored so dead sockets do not become blackhole sinks.
2. **Stage 1 — Capacity-Weighted Probing:** Score each backend with scale-invariant multiplicative UCB, form $p_{t,k} = (1-\gamma)\frac{\tilde{\mu}_k(t)}{\sum_j \tilde{\mu}_j(t)} + \frac{\gamma}{N}$, and sample $d=2$ distinct candidates without replacement.
3. **Stage 2 — Live Queue-Weighted Dispatch:** Compare live local `InFlight` counts across only the $d$ candidates and dispatch to:
   $$a_t = \arg\min_{k \in S_t} \frac{Q_k(t) + 1}{\hat{\mu}_k(t)}$$

---

## Benchmark Results (DES vs. Real Go L7 HTTP Proxy)

All HTTP runs use strict passive Regime B (`1 unit = 20 ms`, `N = 10` persistent TCP pools, `rho = 0.80`, open-loop CRN trace replay, `0` timeouts, `0` errors across all 66 runs). **DES figures report 20-seed `mean ± 95% CI`; HTTP figures report 3-seed `mean ± std` (plus `median [min–max]` for Pareto $\alpha=1.5$).**

### Overview (DES Theory vs. L7 HTTP Proxy)

| Benchmark Regime | Uniform P2C (p99) | Peak EWMA (p99) | BG-P2C RegB (p99) | Key Takeaway |
| :--- | :---: | :---: | :---: | :--- |
| **DES: $10\times$ Skew** (20 seeds, 95% CI) | $1181.51\pm83.04$ | $1224.37\pm72.03$ | **$9.83\pm0.27$** | Avoids Stage-1 collision cliff |
| **HTTP: $10\times$ Skew** (3 seeds, `mean ± std`) | $414.76\pm95.27$ | $331.51\pm93.29$ | **$10.47\pm0.91$** | Real TCP/HTTP confirms Proposition 1 collapse |
| **HTTP: Non-Stationary Shift** (`mean ± std`) | $32.42\pm3.47$ | $19.07\pm1.35$ | **$10.49\pm0.68$** | `SW-UCB` recovers in $64.2$ units vs. $287.1$ (`D-UCB`); `Uniform` recovers in $24.3$ at $32.42$ p99 |
| **HTTP: Pareto $\alpha=1.5$** (`mean ± std`) | $151.96\pm95.77$ | $307.29\pm245.12$ | **$84.14\pm49.57$** | `SW-UCB` avoids tail poisoning ($96.44\%$ TCP reuse) |
| **HTTP: Mixed `/fast` + `/heavy`** (`mean ± std`) | $81.95\pm8.92$ | $59.61\pm5.04$ | **$20.29\pm1.15$** | Per-path `D-UCB` removes cross-route variance |

![L7 HTTP Benchmark Summary](docs/l7_benchmark_summary.png)

### Detailed L7 HTTP Scenario Tables (`mean ± std`, 3 CRN Seeds)

1. **Static $5\times$ Skew** (`3 slow @ 0.2, 7 fast @ 1.0`, `15k` jobs / `2.5k` warmup, `Exp(1)`):
   | Policy | Mean (`± std`) | p95 Mean | p99 (`± std`) | Slow Share | TCP Reuse |
   | :--- | :---: | :---: | :---: | :---: | :---: |
   | Uniform P2C | $4.88\pm0.14$ | $23.73$ | $42.33\pm1.22$ | $0.101$ | $98.61\%$ |
   | Peak EWMA | $3.98\pm0.26$ | $11.68$ | $33.48\pm3.62$ | $0.088$ | $98.37\%$ |
   | **BG-P2C (RegB D-UCB)** | **$2.95\pm0.02$** | **$7.53$** | **$11.25\pm0.16$** | $0.024$ | $98.70\%$ |
   | BG-P2C (RegB SW-UCB) | $3.36\pm0.66$ | $8.03$ | $14.99\pm5.98$ | $0.038$ | $98.49\%$ |
   | BG-P2C (RegA D-UCB, oracle header) | $3.10\pm0.09$ | $8.02$ | $11.89\pm0.85$ | $0.018$ | $98.48\%$ |

2. **Static $10\times$ Skew** (`4 slow @ 0.1, 6 fast @ 1.0`, `15k` jobs / `2.5k` warmup, `Exp(1)`):
   | Policy | Mean (`± std`) | p95 Mean | p99 (`± std`) | Slow Share | TCP Reuse |
   | :--- | :---: | :---: | :---: | :---: | :---: |
   | Uniform P2C | $21.61\pm4.61$ | $174.15$ | $414.76\pm95.27$ | $0.069$ | $96.61\%$ |
   | Peak EWMA | $18.70\pm5.08$ | $159.35$ | $331.51\pm93.29$ | $0.068$ | $96.75\%$ |
   | **BG-P2C (RegB D-UCB)** | **$2.82\pm0.13$** | **$7.38$** | **$10.47\pm0.91$** | $0.005$ | $98.64\%$ |

3. **Non-Stationary Step Shifts** (`[0.2*3 + 1.0*7]` -> `[1.0*7 + 0.2*3]` -> `[0.2*3 + 1.0*7]`, `25k` jobs):
   | Policy | Mean (`± std`) | p99 (`± std`) | Recovery Time (`± std`) |
   | :--- | :---: | :---: | :---: |
   | Uniform P2C | $2.70\pm0.10$ | $32.42\pm3.47$ | $24.3\pm2.5$ |
   | Peak EWMA | $2.48\pm0.01$ | $19.07\pm1.35$ | $26.2\pm5.6$ |
   | BG-P2C (D-Point) | **$2.21\pm0.06$** | **$9.68\pm0.31$** | $168.6\pm152.2$ |
   | BG-P2C (D-UCB) | $2.24\pm0.09$ | $10.11\pm0.78$ | $287.1\pm328.7$ |
   | **BG-P2C (SW-UCB)** | $2.36\pm0.20$ | $10.49\pm0.68$ | **$64.2\pm22.3$** |

4. **Heavy-Tailed Pareto ($\alpha = 1.5$, infinite variance, `15k` jobs, `5×` skew):**
   | Policy | Mean (`± std`) | p95 Mean | p99 (`± std`) | p99 Median `[min–max]` | Slow Share | TCP Reuse |
   | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
   | Uniform P2C | $15.51\pm9.32$ | $90.23$ | $151.96\pm95.77$ | $183.12\ [44.49\text{–}228.28]$ | $0.117$ | $96.00\%$ |
   | Peak EWMA | $30.83\pm23.30$ | $250.50$ | $307.29\pm245.12$ | $347.13\ [44.69\text{–}530.05]$ | $0.112$ | $90.94\%$ |
   | BG-P2C (RegB D-UCB) | $9.76\pm5.53$ | $30.05$ | $148.08\pm143.38$ | **$102.24\ [33.23\text{–}308.78]$** | $0.064$ | $96.15\%$ |
   | **BG-P2C (RegB SW-UCB)** | **$8.96\pm4.68$** | **$27.47$** | **$84.14\pm49.57$** | $103.01\ [27.91\text{–}121.51]$ | $0.071$ | **$96.44\%$** |

5. **Mixed-Route Workload** (`80% POST /fast` $\text{Exp}(0.5)$ + `20% POST /heavy` $\text{Exp}(3.0)$, $\mathbb{E}[S]=1.0, C_V^2=3.0$, `5×` skew):
   | Policy | Mean (`± std`) | p99 (`± std`) | `/fast` p99 Mean | `/heavy` p99 Mean |
   | :--- | :---: | :---: | :---: | :---: |
   | Uniform P2C | $7.63\pm0.69$ | $81.95\pm8.92$ | $75.73$ | $86.48$ |
   | Peak EWMA | $6.38\pm0.59$ | $59.61\pm5.04$ | $58.13$ | $68.62$ |
   | BG-P2C (Global D-UCB) | $4.78\pm0.54$ | $24.31\pm3.64$ | $21.32$ | $31.42$ |
   | **BG-P2C (Route D-UCB)** | **$3.92\pm0.07$** | **$20.29\pm1.15$** | **$18.38$** | **$24.57$** |
   | BG-P2C (Route SW-UCB) | $4.32\pm0.58$ | $38.06\pm27.67$ | $42.58$ | $37.76$ |

---

## Complexity, Microbenchmarks & Limitations

Hot-path `Pick()` latency (`go test -bench=BenchmarkPick -benchmem ./internal/policy`, lock-free `atomic.Pointer[snapshot]`):
- `$N=10$`: `UniformP2C` **$57.12\text{ ns/op}$**, `PeakEWMAP2C` **$81.64\text{ ns/op}$**, `BG-P2C` **$92.20\text{ ns/op}$** (`0 B/op`, `0 allocs/op`).
- `$N=50$`: `UniformP2C` **$46.43\text{ ns/op}$**, `PeakEWMAP2C` **$59.94\text{ ns/op}$**, `BG-P2C` **$182.9\text{ ns/op}$** (`0 B/op`, `0 allocs/op`).

**Complexity & $O(\log N)$ Scaling Remark:** Our current implementation maintains per-backend sampling weights via a flat $O(N)$ prefix scan during snapshot rebuild and selection (`182.9 ns/op` at $N=50$). For large clusters ($N \ge 10^3$), maintaining Stage 1 sampling weights in a **Fenwick tree (Binary Indexed Tree)** reduces both per-request candidate selection and per-completion weight updates to $O(\log N)$ time without changing the algorithm's behavior.

**Operational Scope & Limitations:** Evaluation uses a single centralized Go proxy instance, loopback TCP pools, and simulated FIFO backends with exact mid-flight `REGIME_SHIFT` rate rescaling rather than multi-dispatcher concurrent proxies or OS CPU/memory contention.

---

## Repository Structure & Quickstart

- `cmd/worker` — Calibrated $N$-port single-worker FIFO HTTP backend pool with live `/admin/rate` mid-flight rescaling.
- `cmd/proxy` — Lock-free `atomic.Pointer` L7 reverse proxy (`UniformP2C`, `PeakEWMAP2C`, `BG-P2C`, strict Regime B or `-regime A`).
- `cmd/loadgen` — Open-loop Common Random Numbers (CRN) trace replayer (`exp`, `pareto`, `mixed`) and `REGIME_SHIFT` orchestrator.
- `internal/` — `policy` (Stage 1/2 estimators & snapshot math), `crn` (deterministic arrival/work streams), `metrics` (CSV + jitter/reuse).
- `scripts/` — `sanity_check.ps1`, `run_benchmarks.ps1`, and `analyze_results.py`.

```powershell
# 1. Run unit tests and Pick() allocation benchmarks
go test -v ./...
go test -bench=BenchmarkPick -benchmem ./internal/policy

# 2. Build binaries & verify Milestone 1 sanity check (jitter, TCP reuse, DES calibration)
go build -o bin/worker.exe ./cmd/worker
go build -o bin/proxy.exe ./cmd/proxy
go build -o bin/loadgen.exe ./cmd/loadgen
pwsh -NoProfile -File scripts/sanity_check.ps1

# 3. Run full 5-scenario L7 benchmark sweep and regenerate docs/l7_benchmark_summary.png
pwsh -NoProfile -File scripts/run_benchmarks.ps1
python scripts/analyze_results.py
```
