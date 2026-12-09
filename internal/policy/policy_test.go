package policy

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"
)

func makeBackends(n int) []*Backend {
	out := make([]*Backend, n)
	u, _ := url.Parse("http://127.0.0.1:9000")
	for i := 0; i < n; i++ {
		out[i] = &Backend{ID: i, URL: u}
	}
	return out
}

func TestMultiplicativeUCBScaleInvariance(t *testing.T) {
	samples := []struct {
		srv int
		dur time.Duration
	}{
		{0, 40 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{0, 50 * time.Millisecond},
		{2, 100 * time.Millisecond},
		{1, 250 * time.Millisecond},
		{0, 30 * time.Millisecond},
	}

	for _, win := range []int{0, 4} {
		disc := 0.99
		if win > 0 {
			disc = 1.0
		}
		e1 := newServiceEstimator(3, disc, 0.25, 0.5, win)
		e100 := newServiceEstimator(3, disc, 0.25, 0.5, win)
		for _, s := range samples {
			e1.update(s.srv, s.dur.Seconds())
			e100.update(s.srv, (100 * s.dur).Seconds())
		}
		mu1, sc1 := e1.estimates(true)
		mu100, sc100 := e100.estimates(true)
		for k := 0; k < 3; k++ {
			if math.Abs(mu100[k]-0.01*mu1[k]) > 1e-9 {
				t.Fatalf("win=%d mu100[%d]=%v != 0.01*mu1=%v", win, k, mu100[k], 0.01*mu1[k])
			}
			if math.Abs(sc100[k]-0.01*sc1[k]) > 1e-9 {
				t.Fatalf("win=%d sc100[%d]=%v != 0.01*sc1=%v", win, k, sc100[k], 0.01*sc1[k])
			}
		}
	}
}

func TestErrorAndTimeoutHandling(t *testing.T) {
	cfg := BGP2CConfig{
		N:             2,
		D:             2,
		Gamma:         0.05,
		Discount:      0.99,
		UseUCB:        true,
		UCBC:          0.25,
		NFloor:        0.5,
		TimeoutPolicy: TimeoutPenalize,
	}
	pol, err := NewBGP2C(cfg)
	if err != nil {
		t.Fatalf("NewBGP2C failed: %v", err)
	}

	// Establish baseline mu ~ 10 req/s (100ms) on both servers.
	for i := 0; i < 10; i++ {
		pol.Observe(Observation{BackendID: 0, Route: "/work", QAtDispatch: 0, RTT: 100 * time.Millisecond, StatusCode: 200})
		pol.Observe(Observation{BackendID: 1, Route: "/work", QAtDispatch: 0, RTT: 100 * time.Millisecond, StatusCode: 200})
	}
	before := pol.EstimatedRates("")[0]

	// Fast-fail transport error (0.1ms) must be ignored (no blackhole speedup).
	pol.Observe(Observation{
		BackendID:   0,
		Route:       "/work",
		QAtDispatch: 0,
		RTT:         100 * time.Microsecond,
		StatusCode:  http.StatusBadGateway,
		Err:         errors.New("connection refused"),
	})
	afterFastFail := pol.EstimatedRates("")[0]
	if math.Abs(afterFastFail-before) > 1e-9 {
		t.Fatalf("fast-fail error changed rate: before=%v after=%v", before, afterFastFail)
	}

	// Timeout (5s) under TimeoutPenalize must lower estimated rate on backend 0.
	pol.Observe(Observation{
		BackendID:   0,
		Route:       "/work",
		QAtDispatch: 0,
		RTT:         5 * time.Second,
		StatusCode:  http.StatusGatewayTimeout,
		Err:         context.DeadlineExceeded,
	})
	afterTimeout := pol.EstimatedRates("")[0]
	if !(afterTimeout < before) {
		t.Fatalf("expected timeout penalty to lower mu_hat: before=%v after=%v", before, afterTimeout)
	}
}

func TestRouteAwareSeparation(t *testing.T) {
	pol, err := NewBGP2C(BGP2CConfig{
		N:          2,
		D:          2,
		Gamma:      0.05,
		Discount:   0.99,
		UseUCB:     true,
		UCBC:       0.25,
		NFloor:     0.5,
		RouteAware: true,
	})
	if err != nil {
		t.Fatalf("NewBGP2C failed: %v", err)
	}
	for i := 0; i < 20; i++ {
		pol.Observe(Observation{BackendID: 0, Route: "/fast", RTT: 10 * time.Millisecond, StatusCode: 200})
		pol.Observe(Observation{BackendID: 0, Route: "/heavy", RTT: 100 * time.Millisecond, StatusCode: 200})
	}
	fastEst := pol.EstimatedRates("/fast")[0]
	heavyEst := pol.EstimatedRates("/heavy")[0]
	if fastEst < 80 || fastEst > 120 || heavyEst < 8 || heavyEst > 12 {
		t.Fatalf("unexpected route-aware estimates: fast=%v heavy=%v", fastEst, heavyEst)
	}
}

func TestConcurrentPickObserveSafety(t *testing.T) {
	backends := makeBackends(10)
	policies := []Policy{}

	u, _ := NewUniformP2C(2)
	pewma, _ := NewPeakEWMAP2C(10, 2, 400*time.Millisecond, 1600*time.Millisecond, TimeoutPenalize)
	bg, _ := NewBGP2C(BGP2CConfig{
		N: 10, D: 2, Gamma: 0.05, Discount: 0.995, UseUCB: true, UCBC: 0.25, NFloor: 0.5, RouteAware: true,
	})
	policies = append(policies, u, pewma, bg)

	for _, pol := range policies {
		var wg sync.WaitGroup
		for g := 0; g < 32; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				route := "/fast"
				if id%5 == 0 {
					route = "/heavy"
				}
				for i := 0; i < 400; i++ {
					idx, q := pol.Pick(backends, route)
					if idx < 0 || idx >= len(backends) || q < 0 {
						t.Errorf("invalid Pick result idx=%d q=%d", idx, q)
						return
					}
					pol.Observe(Observation{
						BackendID:   idx,
						Route:       route,
						QAtDispatch: q,
						RTT:         20 * time.Millisecond,
						StatusCode:  200,
					})
					backends[idx].InFlight.Add(-1)
				}
			}(g)
		}
		wg.Wait()
		for _, b := range backends {
			if got := b.InFlight.Load(); got != 0 {
				t.Fatalf("InFlight leak on backend %d: %d", b.ID, got)
			}
		}
	}
}

func BenchmarkPick(b *testing.B) {
	for _, n := range []int{10, 50} {
		backends := makeBackends(n)
		u, _ := NewUniformP2C(2)
		pewma, _ := NewPeakEWMAP2C(n, 2, 400*time.Millisecond, 1600*time.Millisecond, TimeoutPenalize)
		bg, _ := NewBGP2C(BGP2CConfig{
			N: n, D: 2, Gamma: 0.05, Discount: 1.0 - 1.0/float64(20*n), UseUCB: true, UCBC: 0.25, NFloor: 0.5,
		})
		for _, tc := range []struct {
			name string
			pol  Policy
		}{
			{"Uniform", u},
			{"PeakEWMA", pewma},
			{"BGP2C", bg},
		} {
			b.Run(tc.name+"_N"+string(rune('0'+n/10))+"0", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					idx, _ := tc.pol.Pick(backends, "/work")
					backends[idx].InFlight.Add(-1)
				}
			})
		}
	}
}
