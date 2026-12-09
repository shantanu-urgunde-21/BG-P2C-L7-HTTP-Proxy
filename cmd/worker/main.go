package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type workItem struct {
	workUnits float64
	done      chan int64
}

type fifoBackend struct {
	id          int
	unit        time.Duration
	rateBits    atomic.Uint64
	queue       chan *workItem
	rateChanged chan struct{}
}

func newFIFOBackend(id int, initialRate float64, unit time.Duration, queueCap int) *fifoBackend {
	b := &fifoBackend{
		id:          id,
		unit:        unit,
		queue:       make(chan *workItem, queueCap),
		rateChanged: make(chan struct{}, 1),
	}
	b.rateBits.Store(math.Float64bits(initialRate))
	return b
}

func (b *fifoBackend) runFIFO(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case item := <-b.queue:
			b.processItem(ctx, item)
		}
	}
}

func (b *fifoBackend) processItem(ctx context.Context, item *workItem) {
	// Drain any rateChanged notification emitted while idle so it doesn't wake this job spuriously.
	select {
	case <-b.rateChanged:
	default:
	}

	svcStart := time.Now()
	remWork := item.workUnits
	curRate := math.Float64frombits(b.rateBits.Load())
	lastT := svcStart

	dur := time.Duration((remWork / curRate) * float64(b.unit))
	if dur <= 0 {
		item.done <- 0
		return
	}

	timer := time.NewTimer(dur)
	for {
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			item.done <- time.Since(svcStart).Nanoseconds()
			return
		case <-b.rateChanged:
			now := time.Now()
			elapsedUnits := float64(now.Sub(lastT)) / float64(b.unit)
			remWork -= elapsedUnits * curRate
			lastT = now
			curRate = math.Float64frombits(b.rateBits.Load())
			if remWork <= 0 {
				timer.Stop()
				item.done <- time.Since(svcStart).Nanoseconds()
				return
			}
			newRem := time.Duration((remWork / curRate) * float64(b.unit))
			if newRem <= 0 {
				timer.Stop()
				item.done <- time.Since(svcStart).Nanoseconds()
				return
			}
			// Go 1.24+ synchronous unbuffered timer channels make Reset race-free without manual drain.
			timer.Reset(newRem)
		}
	}
}

func (b *fifoBackend) handler() http.Handler {
	mux := http.NewServeMux()
	idStr := strconv.Itoa(b.id)

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})

	mux.HandleFunc("/admin/rate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var newRate float64
		if q := r.URL.Query().Get("rate"); q != "" {
			v, err := strconv.ParseFloat(q, 64)
			if err != nil {
				http.Error(w, "invalid rate query param", http.StatusBadRequest)
				return
			}
			newRate = v
		} else {
			var payload struct {
				Rate float64 `json:"rate"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&payload); err != nil {
				http.Error(w, "invalid JSON payload", http.StatusBadRequest)
				return
			}
			newRate = payload.Rate
		}
		if newRate <= 0 || math.IsNaN(newRate) || math.IsInf(newRate, 0) {
			http.Error(w, "rate must be finite and > 0", http.StatusBadRequest)
			return
		}
		b.rateBits.Store(math.Float64bits(newRate))
		select {
		case b.rateChanged <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	})

	workHandler := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		rawUnits := r.Header.Get("X-Work-Units")
		if rawUnits == "" {
			http.Error(w, "missing X-Work-Units header", http.StatusBadRequest)
			return
		}
		units, err := strconv.ParseFloat(rawUnits, 64)
		if err != nil || units <= 0 || math.IsNaN(units) || math.IsInf(units, 0) {
			http.Error(w, "invalid X-Work-Units header", http.StatusBadRequest)
			return
		}

		item := &workItem{
			workUnits: units,
			done:      make(chan int64, 1),
		}
		select {
		case b.queue <- item:
		case <-r.Context().Done():
			return
		}

		select {
		case svcNs := <-item.done:
			w.Header().Set("X-Backend-Id", idStr)
			w.Header().Set("X-Service-Ns", strconv.FormatInt(svcNs, 10))
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			return
		}
	}

	mux.HandleFunc("/work", workHandler)
	mux.HandleFunc("/fast", workHandler)
	mux.HandleFunc("/heavy", workHandler)
	return mux
}

func parseRates(raw string, n int) ([]float64, error) {
	if raw == "" {
		out := make([]float64, n)
		for i := range out {
			out[i] = 1.0
		}
		return out, nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) != n {
		return nil, fmt.Errorf("expected %d rates, got %d", n, len(parts))
	}
	out := make([]float64, n)
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("invalid rate[%d]=%q", i, p)
		}
		out[i] = v
	}
	return out, nil
}

func main() {
	n := flag.Int("n", 10, "number of FIFO HTTP backend listeners")
	basePort := flag.Int("base-port", 19000, "starting TCP port for backends")
	ratesRaw := flag.String("rates", "", "comma-separated initial service rates (default all 1.0)")
	unitMs := flag.Int("unit-ms", 20, "milliseconds per virtual time unit")
	queueCap := flag.Int("queue-cap", 4096, "FIFO channel capacity per backend")
	flag.Parse()

	if *n < 1 || *unitMs < 1 || *queueCap < 1 {
		log.Fatalf("invalid flags: n=%d unit-ms=%d queue-cap=%d", *n, *unitMs, *queueCap)
	}
	rates, err := parseRates(*ratesRaw, *n)
	if err != nil {
		log.Fatalf("invalid -rates: %v", err)
	}

	unit := time.Duration(*unitMs) * time.Millisecond
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	servers := make([]*http.Server, *n)
	var wg sync.WaitGroup

	for i := 0; i < *n; i++ {
		b := newFIFOBackend(i, rates[i], unit, *queueCap)
		wg.Add(1)
		go func(be *fifoBackend) {
			defer wg.Done()
			be.runFIFO(ctx)
		}(b)

		addr := fmt.Sprintf("127.0.0.1:%d", *basePort+i)
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			log.Fatalf("listen %s: %v", addr, err)
		}
		srv := &http.Server{
			Addr:              addr,
			Handler:           b.handler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		servers[i] = srv

		wg.Add(1)
		go func(s *http.Server, l net.Listener) {
			defer wg.Done()
			if err := s.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("server %s error: %v", s.Addr, err)
			}
		}(srv, ln)
	}

	log.Printf("worker ready: n=%d ports=%d..%d unit=%v rates=%v", *n, *basePort, *basePort+*n-1, unit, rates)
	<-ctx.Done()

	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(shutCtx)
	}
	wg.Wait()
}
