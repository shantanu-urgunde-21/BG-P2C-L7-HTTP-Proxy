package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/shantanu-urgunde-21/BG-P2C-L7-HTTP-Proxy/internal/policy"
)

func parseBackends(raw string, n, basePort int) ([]*policy.Backend, error) {
	var urls []string
	if raw != "" {
		for _, part := range strings.Split(raw, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed != "" {
				urls = append(urls, trimmed)
			}
		}
	} else {
		for i := 0; i < n; i++ {
			urls = append(urls, fmt.Sprintf("http://127.0.0.1:%d", basePort+i))
		}
	}
	if len(urls) < 1 {
		return nil, fmt.Errorf("at least 1 backend is required")
	}
	backends := make([]*policy.Backend, len(urls))
	for i, rawURL := range urls {
		parsed, err := url.Parse(rawURL)
		if err != nil {
			return nil, fmt.Errorf("invalid backend URL %q: %w", rawURL, err)
		}
		backends[i] = &policy.Backend{ID: i, URL: parsed}
	}
	return backends, nil
}

func buildPolicy(
	name string,
	n, d int,
	gamma, discount float64,
	window int,
	ucbC, nFloor float64,
	routeAware bool,
	tauDecayUnits, tauIdleUnits float64,
	unitMs int,
	tp policy.TimeoutPolicy,
) (policy.Policy, error) {
	if discount == 0 {
		discount = 1.0 - 1.0/float64(20*n)
	}
	unit := time.Duration(unitMs) * time.Millisecond

	switch name {
	case "uniform":
		return policy.NewUniformP2C(d)
	case "peakewma":
		tauDecay := time.Duration(tauDecayUnits * float64(unit))
		tauIdle := time.Duration(tauIdleUnits * float64(unit))
		return policy.NewPeakEWMAP2C(n, d, tauDecay, tauIdle, tp)
	case "bgp2c-ducb":
		return policy.NewBGP2C(policy.BGP2CConfig{
			N: n, D: d, Gamma: gamma, Discount: discount, WindowSize: 0,
			UseUCB: true, UCBC: ucbC, NFloor: nFloor, RouteAware: routeAware, TimeoutPolicy: tp,
		})
	case "bgp2c-dpoint":
		return policy.NewBGP2C(policy.BGP2CConfig{
			N: n, D: d, Gamma: gamma, Discount: discount, WindowSize: 0,
			UseUCB: false, UCBC: ucbC, NFloor: nFloor, RouteAware: routeAware, TimeoutPolicy: tp,
		})
	case "bgp2c-swucb":
		win := window
		if win <= 0 {
			win = 50 * n
		}
		return policy.NewBGP2C(policy.BGP2CConfig{
			N: n, D: d, Gamma: gamma, Discount: 1.0, WindowSize: win,
			UseUCB: true, UCBC: ucbC, NFloor: nFloor, RouteAware: routeAware, TimeoutPolicy: tp,
		})
	default:
		return nil, fmt.Errorf("unknown -policy %q", name)
	}
}

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:18080", "proxy HTTP listen address")
	backendsRaw := flag.String("backends", "", "comma-separated backend URLs (optional, overrides -n/-base-port)")
	nFlag := flag.Int("n", 10, "number of backends when -backends is unset")
	basePort := flag.Int("base-port", 19000, "starting worker port when -backends is unset")
	policyName := flag.String("policy", "bgp2c-ducb", "uniform|peakewma|bgp2c-ducb|bgp2c-swucb|bgp2c-dpoint")
	dFlag := flag.Int("d", 2, "probe fan-out d")
	gammaFlag := flag.Float64("gamma", 0.05, "exploration floor gamma in [0, 1]")
	discountFlag := flag.Float64("discount", 0, "D-UCB discount factor (0 => auto 1 - 1/(20*N))")
	windowFlag := flag.Int("window", 0, "SW-UCB window size (0 => auto 50*N)")
	ucbCFlag := flag.Float64("ucb-c", 0.25, "multiplicative UCB exploration constant c")
	nFloorFlag := flag.Float64("n-floor", 0.5, "effective sample count floor epsilon")
	routeAware := flag.Bool("route-aware", false, "maintain per-route BG-P2C estimators keyed by r.URL.Path")
	unitMs := flag.Int("unit-ms", 20, "milliseconds per virtual time unit")
	tauDecayUnits := flag.Float64("tau-decay-units", 20.0, "Peak EWMA decay tau in virtual units")
	tauIdleUnits := flag.Float64("tau-idle-units", 80.0, "Peak EWMA idle tau in virtual units")
	regime := flag.String("regime", "B", "observability regime: B (passive RTT only) or A (opt-in X-Service-Ns)")
	upstreamTimeout := flag.Duration("upstream-timeout", 30*time.Second, "per-request upstream timeout")
	timeoutPolRaw := flag.String("timeout-policy", "penalize", "timeout handling in Observe: penalize|ignore")
	flag.Parse()

	if *regime != "A" && *regime != "B" {
		log.Fatalf("invalid -regime %q: must be A or B", *regime)
	}
	tp := policy.TimeoutPolicy(*timeoutPolRaw)
	if tp != policy.TimeoutPenalize && tp != policy.TimeoutIgnore {
		log.Fatalf("invalid -timeout-policy %q: must be penalize or ignore", *timeoutPolRaw)
	}

	backends, err := parseBackends(*backendsRaw, *nFlag, *basePort)
	if err != nil {
		log.Fatalf("parseBackends: %v", err)
	}
	pol, err := buildPolicy(
		*policyName, len(backends), *dFlag, *gammaFlag, *discountFlag, *windowFlag,
		*ucbCFlag, *nFloorFlag, *routeAware, *tauDecayUnits, *tauIdleUnits, *unitMs, tp,
	)
	if err != nil {
		log.Fatalf("buildPolicy: %v", err)
	}

	transport := &http.Transport{
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
	}
	client := &http.Client{Transport: transport}

	var connTotal, connReused, reqTotal, timeouts, errs atomic.Int64
	isRegimeA := *regime == "A"

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/admin/stats", func(w http.ResponseWriter, r *http.Request) {
		tot := connTotal.Load()
		reused := connReused.Load()
		ratio := 0.0
		if tot > 0 {
			ratio = float64(reused) / float64(tot)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"conn_total":  tot,
			"conn_reused": reused,
			"reuse_ratio": ratio,
			"requests":    reqTotal.Load(),
			"timeouts":    timeouts.Load(),
			"errors":      errs.Load(),
		})
	})
	mux.HandleFunc("/admin/reset-stats", func(w http.ResponseWriter, r *http.Request) {
		connTotal.Store(0)
		connReused.Store(0)
		reqTotal.Store(0)
		timeouts.Store(0)
		errs.Store(0)
		w.WriteHeader(http.StatusOK)
	})

	forward := func(w http.ResponseWriter, r *http.Request) {
		reqTotal.Add(1)
		pickStart := time.Now()
		idx, qAtDispatch := pol.Pick(backends, r.URL.Path)
		pickNs := time.Since(pickStart).Nanoseconds()
		defer backends[idx].InFlight.Add(-1)

		targetURL := *backends[idx].URL
		targetURL.Path = r.URL.Path

		upCtx, cancel := context.WithTimeout(r.Context(), *upstreamTimeout)
		defer cancel()

		traceCtx := httptrace.WithClientTrace(upCtx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				connTotal.Add(1)
				if info.Reused {
					connReused.Add(1)
				}
			},
		})
		upReq, err := http.NewRequestWithContext(traceCtx, r.Method, targetURL.String(), r.Body)
		if err != nil {
			errs.Add(1)
			http.Error(w, "bad upstream request", http.StatusInternalServerError)
			return
		}
		if wu := r.Header.Get("X-Work-Units"); wu != "" {
			upReq.Header.Set("X-Work-Units", wu)
		}

		reqStart := time.Now()
		resp, err := client.Do(upReq)
		rtt := time.Since(reqStart)

		w.Header().Set("Server-Timing", fmt.Sprintf("pick;dur=%.6f", float64(pickNs)/1e6))
		w.Header().Set("X-Backend-Id", strconv.Itoa(idx))
		w.Header().Set("X-Queue-At-Dispatch", strconv.FormatInt(qAtDispatch, 10))

		if err != nil {
			status := http.StatusBadGateway
			if errors.Is(err, context.DeadlineExceeded) {
				status = http.StatusGatewayTimeout
				timeouts.Add(1)
			} else {
				errs.Add(1)
			}
			pol.Observe(policy.Observation{
				BackendID:   idx,
				Route:       r.URL.Path,
				QAtDispatch: qAtDispatch,
				RTT:         rtt,
				StatusCode:  status,
				Err:         err,
			})
			w.WriteHeader(status)
			return
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		var svcDur time.Duration
		svcHeader := resp.Header.Get("X-Service-Ns")
		if svcHeader != "" {
			w.Header().Set("X-Service-Ns", svcHeader)
			// Observability gate: Regime B must never parse X-Service-Ns.
			if isRegimeA {
				if ns, parseErr := strconv.ParseInt(svcHeader, 10, 64); parseErr == nil && ns > 0 {
					svcDur = time.Duration(ns)
				}
			}
		}

		pol.Observe(policy.Observation{
			BackendID:   idx,
			Route:       r.URL.Path,
			QAtDispatch: qAtDispatch,
			RTT:         rtt,
			ServiceTime: svcDur,
			StatusCode:  resp.StatusCode,
		})
		w.WriteHeader(resp.StatusCode)
	}

	mux.HandleFunc("/work", forward)
	mux.HandleFunc("/fast", forward)
	mux.HandleFunc("/heavy", forward)

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("proxy ready: listen=%s policy=%s d=%d regime=%s routeAware=%v backends=%d",
		*listenAddr, *policyName, *dFlag, *regime, *routeAware, len(backends))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
}
