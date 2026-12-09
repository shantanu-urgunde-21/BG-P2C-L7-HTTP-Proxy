package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func postWork(t *testing.T, client *http.Client, url string, units string) time.Duration {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("X-Work-Units", units)
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do(%s): %v", url, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	return time.Since(start)
}

func TestWorkerStrictFIFO(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := newFIFOBackend(0, 1.0, 20*time.Millisecond, 64)
	go b.runFIFO(ctx)
	srv := httptest.NewServer(b.handler())
	defer srv.Close()

	var wg sync.WaitGroup
	durs := make([]time.Duration, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			durs[idx] = postWork(t, srv.Client(), srv.URL+"/work", "4.0")
		}(i)
	}
	wg.Wait()

	maxDur := durs[0]
	if durs[1] > maxDur {
		maxDur = durs[1]
	}
	// Two sequential 80ms jobs must take ~160ms for the second completion.
	if maxDur < 140*time.Millisecond {
		t.Fatalf("expected FIFO queueing >= 140ms, got durs=%v", durs)
	}
}

func TestWorkerMidFlightRegimeShift(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := newFIFOBackend(0, 1.0, 20*time.Millisecond, 64)
	go b.runFIFO(ctx)
	srv := httptest.NewServer(b.handler())
	defer srv.Close()

	// Slowdown: 10 units = 200ms at rate=1.0; after 80ms (~4 units done), drop rate to 0.5 -> +240ms -> ~320ms.
	var slowDur time.Duration
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		slowDur = postWork(t, srv.Client(), srv.URL+"/work", "10.0")
	}()
	time.Sleep(80 * time.Millisecond)
	resp, err := srv.Client().Post(srv.URL+"/admin/rate", "application/json", strings.NewReader(`{"rate":0.5}`))
	if err != nil {
		t.Fatalf("admin rate slowdown: %v", err)
	}
	resp.Body.Close()
	wg.Wait()
	if slowDur < 270*time.Millisecond || slowDur > 480*time.Millisecond {
		t.Fatalf("slowdown duration %v outside [270ms, 480ms]", slowDur)
	}

	// Reset to rate=1.0, then speedup: 20 units = 400ms; after 80ms (~4 units done), jump rate to 4.0 -> +80ms -> ~160ms.
	resp, err = srv.Client().Post(srv.URL+"/admin/rate?rate=1.0", "", nil)
	if err != nil {
		t.Fatalf("admin rate reset: %v", err)
	}
	resp.Body.Close()

	var fastDur time.Duration
	wg.Add(1)
	go func() {
		defer wg.Done()
		fastDur = postWork(t, srv.Client(), srv.URL+"/work", "20.0")
	}()
	time.Sleep(80 * time.Millisecond)
	resp, err = srv.Client().Post(srv.URL+"/admin/rate", "application/json", strings.NewReader(`{"rate":4.0}`))
	if err != nil {
		t.Fatalf("admin rate speedup: %v", err)
	}
	resp.Body.Close()
	wg.Wait()
	if fastDur < 130*time.Millisecond || fastDur > 260*time.Millisecond {
		t.Fatalf("speedup duration %v outside [130ms, 260ms]", fastDur)
	}
}
