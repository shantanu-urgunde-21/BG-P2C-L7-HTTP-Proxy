package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shantanu-urgunde-21/BG-P2C-L7-HTTP-Proxy/internal/trace"
)

type reqRecord struct {
	reqID       int
	scheduledNs int64
	sendNs      int64
	doneNs      int64
	pickNs      int64
	backendID   int
	qAtDispatch int64
	serviceNs   int64
	status      int
	route       string
}

type shiftEvent struct {
	offset time.Duration
	rates  []float64
}

func parseShifts(raw string, n int, unit time.Duration) ([]shiftEvent, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var shifts []shiftEvent
	for _, entry := range strings.Split(raw, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.SplitN(entry, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid shift entry %q", entry)
		}
		tUnits, err := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
		if err != nil || tUnits < 0 {
			return nil, fmt.Errorf("invalid shift time %q", parts[0])
		}
		rateStrs := strings.Split(parts[1], ",")
		if len(rateStrs) != n {
			return nil, fmt.Errorf("shift at %v expected %d rates, got %d", tUnits, n, len(rateStrs))
		}
		rates := make([]float64, n)
		for i, rs := range rateStrs {
			r, err := strconv.ParseFloat(strings.TrimSpace(rs), 64)
			if err != nil || r <= 0 {
				return nil, fmt.Errorf("invalid rate %q", rs)
			}
			rates[i] = r
		}
		shifts = append(shifts, shiftEvent{
			offset: time.Duration(tUnits * float64(unit)),
			rates:  rates,
		})
	}
	sort.Slice(shifts, func(i, j int) bool { return shifts[i].offset < shifts[j].offset })
	return shifts, nil
}

func parsePickNs(serverTiming string) int64 {
	// Expected format: "pick;dur=0.0123" (ms)
	idx := strings.Index(serverTiming, "dur=")
	if idx < 0 {
		return 0
	}
	valStr := serverTiming[idx+4:]
	if semi := strings.IndexByte(valStr, ';'); semi >= 0 {
		valStr = valStr[:semi]
	}
	if comma := strings.IndexByte(valStr, ','); comma >= 0 {
		valStr = valStr[:comma]
	}
	ms, err := strconv.ParseFloat(strings.TrimSpace(valStr), 64)
	if err != nil {
		return 0
	}
	return int64(ms * 1e6)
}

func percentileSorted(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	pos := (p / 100.0) * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

func writeCSV(path string, recs []reqRecord) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write([]string{
		"req_id", "scheduled_ns", "send_ns", "done_ns", "pick_ns",
		"backend_id", "q_at_dispatch", "service_ns", "status", "route",
	}); err != nil {
		return err
	}
	for _, r := range recs {
		if err := w.Write([]string{
			strconv.Itoa(r.reqID),
			strconv.FormatInt(r.scheduledNs, 10),
			strconv.FormatInt(r.sendNs, 10),
			strconv.FormatInt(r.doneNs, 10),
			strconv.FormatInt(r.pickNs, 10),
			strconv.Itoa(r.backendID),
			strconv.FormatInt(r.qAtDispatch, 10),
			strconv.FormatInt(r.serviceNs, 10),
			strconv.Itoa(r.status),
			r.route,
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func main() {
	proxyURL := flag.String("proxy", "http://127.0.0.1:18080", "proxy base URL")
	workerBasePort := flag.Int("worker-base-port", 19000, "starting worker port for /admin/rate")
	nFlag := flag.Int("n", 10, "number of backend workers")
	jobs := flag.Int("jobs", 15000, "total requests to generate")
	warmup := flag.Int("warmup", 3000, "warmup requests excluded from summary percentiles")
	lambda := flag.Float64("lambda", 6.08, "arrival rate in virtual jobs/unit")
	unitMs := flag.Int("unit-ms", 20, "milliseconds per virtual time unit")
	seed := flag.Uint64("seed", 0, "CRN seed")
	dist := flag.String("dist", "exp", "work distribution: exp|pareto|mixed")
	paretoAlpha := flag.Float64("pareto-alpha", 2.1, "Pareto shape alpha > 1")
	shiftsRaw := flag.String("shifts", "", "semicolon-separated REGIME_SHIFT specs: timeUnits:r0,r1,...;...")
	clientTimeout := flag.Duration("client-timeout", 35*time.Second, "per-request HTTP client timeout")
	outCSV := flag.String("out-csv", "", "optional output CSV path")
	flag.Parse()

	if *warmup < 0 || *warmup >= *jobs {
		log.Fatalf("warmup (%d) must satisfy 0 <= warmup < jobs (%d)", *warmup, *jobs)
	}
	unit := time.Duration(*unitMs) * time.Millisecond
	shifts, err := parseShifts(*shiftsRaw, *nFlag, unit)
	if err != nil {
		log.Fatalf("parseShifts: %v", err)
	}

	specs, err := trace.Generate(trace.Config{
		NJobs:         *jobs,
		LambdaVirtual: *lambda,
		UnitDuration:  unit,
		Seed:          *seed,
		Dist:          *dist,
		ParetoAlpha:   *paretoAlpha,
	})
	if err != nil {
		log.Fatalf("trace.Generate: %v", err)
	}

	transport := &http.Transport{
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 1024,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   *clientTimeout,
	}

	baseProxy := strings.TrimRight(*proxyURL, "/")
	if resp, err := client.Post(baseProxy+"/admin/reset-stats", "", nil); err == nil {
		resp.Body.Close()
	}

	records := make([]reqRecord, *jobs)
	var wg sync.WaitGroup
	runStart := time.Now().Add(50 * time.Millisecond)

	if len(shifts) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, sh := range shifts {
				target := runStart.Add(sh.offset)
				if rem := time.Until(target); rem > 0 {
					time.Sleep(rem)
				}
				var shiftWG sync.WaitGroup
				for k, rate := range sh.rates {
					shiftWG.Add(1)
					go func(port int, r float64) {
						defer shiftWG.Done()
						body := fmt.Sprintf(`{"rate":%.8f}`, r)
						u := fmt.Sprintf("http://127.0.0.1:%d/admin/rate", port)
						resp, err := client.Post(u, "application/json", bytes.NewBufferString(body))
						if err != nil {
							log.Printf("shift port %d error: %v", port, err)
							return
						}
						resp.Body.Close()
					}(*workerBasePort+k, rate)
				}
				shiftWG.Wait()
			}
		}()
	}

	for _, sp := range specs {
		target := runStart.Add(sp.Offset)
		for {
			now := time.Now()
			if !now.Before(target) {
				break
			}
			rem := target.Sub(now)
			if rem > 4*time.Millisecond {
				time.Sleep(rem - 3*time.Millisecond)
			} else {
				runtime.Gosched()
			}
		}

		wg.Add(1)
		go func(spec trace.RequestSpec) {
			defer wg.Done()
			sendNs := time.Since(runStart).Nanoseconds()
			httpReq, err := http.NewRequest(http.MethodPost, baseProxy+spec.Route, nil)
			if err != nil {
				records[spec.ID] = reqRecord{
					reqID: spec.ID, scheduledNs: spec.Offset.Nanoseconds(), sendNs: sendNs,
					doneNs: time.Since(runStart).Nanoseconds(), backendID: -1, status: 0, route: spec.Route,
				}
				return
			}
			httpReq.Header.Set("X-Work-Units", strconv.FormatFloat(spec.WorkUnits, 'f', 9, 64))

			resp, err := client.Do(httpReq)
			doneNs := time.Since(runStart).Nanoseconds()
			if err != nil {
				records[spec.ID] = reqRecord{
					reqID: spec.ID, scheduledNs: spec.Offset.Nanoseconds(), sendNs: sendNs,
					doneNs: doneNs, backendID: -1, status: 0, route: spec.Route,
				}
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()

			beID, _ := strconv.Atoi(resp.Header.Get("X-Backend-Id"))
			qDisp, _ := strconv.ParseInt(resp.Header.Get("X-Queue-At-Dispatch"), 10, 64)
			svcNs, _ := strconv.ParseInt(resp.Header.Get("X-Service-Ns"), 10, 64)
			pickNs := parsePickNs(resp.Header.Get("Server-Timing"))

			records[spec.ID] = reqRecord{
				reqID:       spec.ID,
				scheduledNs: spec.Offset.Nanoseconds(),
				sendNs:      sendNs,
				doneNs:      doneNs,
				pickNs:      pickNs,
				backendID:   beID,
				qAtDispatch: qDisp,
				serviceNs:   svcNs,
				status:      resp.StatusCode,
				route:       spec.Route,
			}
		}(sp)
	}

	wg.Wait()

	if *outCSV != "" {
		if err := writeCSV(*outCSV, records); err != nil {
			log.Fatalf("writeCSV: %v", err)
		}
	}

	var stats struct {
		ConnTotal  int64   `json:"conn_total"`
		ConnReused int64   `json:"conn_reused"`
		ReuseRatio float64 `json:"reuse_ratio"`
		Timeouts   int64   `json:"timeouts"`
		Errors     int64   `json:"errors"`
	}
	if resp, err := client.Get(baseProxy + "/admin/stats"); err == nil {
		_ = json.NewDecoder(resp.Body).Decode(&stats)
		resp.Body.Close()
	}

	postN := *jobs - *warmup
	sojMs := make([]float64, 0, postN)
	jitMs := make([]float64, 0, postN)
	pickUs := make([]float64, 0, postN)
	var sumSojMs float64
	okCount, timeoutCount, errCount := 0, 0, 0

	for _, r := range records[*warmup:] {
		jitMs = append(jitMs, float64(r.sendNs-r.scheduledNs)/1e6)
		pickUs = append(pickUs, float64(r.pickNs)/1e3)
		switch r.status {
		case http.StatusOK:
			okCount++
			ms := float64(r.doneNs-r.scheduledNs) / 1e6
			sojMs = append(sojMs, ms)
			sumSojMs += ms
		case http.StatusGatewayTimeout:
			timeoutCount++
		default:
			errCount++
		}
	}

	sort.Float64s(sojMs)
	sort.Float64s(jitMs)
	sort.Float64s(pickUs)

	meanMs := 0.0
	if len(sojMs) > 0 {
		meanMs = sumSojMs / float64(len(sojMs))
	}
	p95Ms := percentileSorted(sojMs, 95)
	p99Ms := percentileSorted(sojMs, 99)
	unitF := float64(*unitMs)

	fmt.Printf("jobs=%d warmup=%d ok=%d timeouts=%d errors=%d unit_ms=%d\n",
		*jobs, *warmup, okCount, timeoutCount, errCount, *unitMs)
	fmt.Printf("pacer_jitter_ms p50=%.3f p99=%.3f\n",
		percentileSorted(jitMs, 50), percentileSorted(jitMs, 99))
	fmt.Printf("proxy_conn_reuse=%.2f%% (%d/%d)\n",
		stats.ReuseRatio*100.0, stats.ConnReused, stats.ConnTotal)
	fmt.Printf("pick_us p50=%.2f p99=%.2f\n",
		percentileSorted(pickUs, 50), percentileSorted(pickUs, 99))
	fmt.Printf("sojourn_ms mean=%.2f p95=%.2f p99=%.2f\n", meanMs, p95Ms, p99Ms)
	fmt.Printf("sojourn_units mean=%.3f p95=%.3f p99=%.3f\n",
		meanMs/unitF, p95Ms/unitF, p99Ms/unitF)
}
