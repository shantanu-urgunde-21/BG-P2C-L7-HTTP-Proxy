package policy

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// TimeoutPolicy controls how upstream request timeouts update estimator state.
type TimeoutPolicy string

const (
	TimeoutPenalize TimeoutPolicy = "penalize"
	TimeoutIgnore   TimeoutPolicy = "ignore"
)

// Backend represents one upstream server and its proxy-local in-flight count Q_k(t).
type Backend struct {
	ID       int
	URL      *url.URL
	InFlight atomic.Int64
}

// Observation carries completion feedback from proxy to Policy.Observe.
// Under Regime B, ServiceTime must remain 0.
type Observation struct {
	BackendID   int
	Route       string
	QAtDispatch int64
	RTT         time.Duration
	ServiceTime time.Duration
	StatusCode  int
	Err         error
}

// Policy defines the routing and passive-feedback contract.
type Policy interface {
	Pick(backends []*Backend, route string) (idx int, qAtDispatch int64)
	Observe(obs Observation)
}

func shouldRecordObservation(obs Observation, tp TimeoutPolicy) (bool, time.Duration) {
	if obs.Err != nil || obs.StatusCode >= 500 || obs.StatusCode == 0 {
		isTimeout := errors.Is(obs.Err, context.DeadlineExceeded) || obs.StatusCode == http.StatusGatewayTimeout
		if isTimeout && tp == TimeoutPenalize {
			return true, obs.RTT
		}
		// Always ignore fast-fail transport errors (e.g., ECONNREFUSED/reset) to prevent blackholing.
		return false, 0
	}
	return true, obs.RTT
}

func sampleUniformWithoutReplacement(n, d int, dst []int) []int {
	if d == 1 {
		dst[0] = rand.IntN(n)
		return dst[:1]
	}
	if d == 2 {
		i := rand.IntN(n)
		j := rand.IntN(n - 1)
		if j >= i {
			j++
		}
		dst[0], dst[1] = i, j
		return dst[:2]
	}
	chosen := dst[:0]
	for len(chosen) < d {
		c := rand.IntN(n)
		dup := false
		for _, prev := range chosen {
			if prev == c {
				dup = true
				break
			}
		}
		if !dup {
			chosen = append(chosen, c)
		}
	}
	return chosen
}

func sampleWeightedWithoutReplacement(probs []float64, d int, dst []int) []int {
	n := len(probs)
	var remMass float64
	for _, p := range probs {
		remMass += p
	}
	chosen := dst[:0]
	for draw := 0; draw < d; draw++ {
		u := rand.Float64() * remMass
		var acc float64
		selected := -1
		lastValid := -1
		for idx := 0; idx < n; idx++ {
			already := false
			for _, prev := range chosen {
				if prev == idx {
					already = true
					break
				}
			}
			if already {
				continue
			}
			lastValid = idx
			acc += probs[idx]
			if acc > u {
				selected = idx
				break
			}
		}
		if selected == -1 {
			selected = lastValid
		}
		chosen = append(chosen, selected)
		remMass -= probs[selected]
	}
	return chosen
}

func pickMinCost(cands []int, costs []float64, tol float64) int {
	var tieBuf [16]int
	ties := tieBuf[:0]
	if len(cands) > len(tieBuf) {
		ties = make([]int, 0, len(cands))
	}
	bestCost := costs[0]
	ties = append(ties, cands[0])
	for i := 1; i < len(cands); i++ {
		c := costs[i]
		if c < bestCost-tol {
			bestCost = c
			ties = ties[:0]
			ties = append(ties, cands[i])
		} else if math.Abs(c-bestCost) <= tol {
			ties = append(ties, cands[i])
		}
	}
	if len(ties) == 1 {
		return ties[0]
	}
	return ties[rand.IntN(len(ties))]
}

func pickWithUniformFallback(backends []*Backend, d int) (int, int64) {
	var candBuf [16]int
	var costBuf [16]float64
	candsSlice := candBuf[:d]
	costsSlice := costBuf[:d]
	if d > len(candBuf) {
		candsSlice = make([]int, d)
		costsSlice = make([]float64, d)
	}
	cands := sampleUniformWithoutReplacement(len(backends), d, candsSlice)
	for i, c := range cands {
		costsSlice[i] = float64(backends[c].InFlight.Load())
	}
	winner := pickMinCost(cands, costsSlice, 0.0)
	q := backends[winner].InFlight.Add(1) - 1
	return winner, q
}

// UniformP2C samples d distinct backends uniformly and dispatches to min InFlight.
type UniformP2C struct {
	d int
}

// NewUniformP2C creates a UniformP2C router with probe fan-out d.
func NewUniformP2C(d int) (*UniformP2C, error) {
	if d < 1 {
		return nil, fmt.Errorf("d must be >= 1, got %d", d)
	}
	return &UniformP2C{d: d}, nil
}

// Pick selects a backend uniformly via P2C and increments InFlight.
func (u *UniformP2C) Pick(backends []*Backend, _ string) (int, int64) {
	return pickWithUniformFallback(backends, u.d)
}

// Observe is a no-op for UniformP2C.
func (u *UniformP2C) Observe(_ Observation) {}

type peakSnapshot struct {
	pewma      []float64
	lastNs     []int64
	hasSample  []bool
	defaultLat float64
}

// PeakEWMAP2C implements uniform d-probing with asymmetric Peak EWMA latency cost.
type PeakEWMAP2C struct {
	n           int
	d           int
	tauDecaySec float64
	tauIdleSec  float64
	tp          TimeoutPolicy
	snap        atomic.Pointer[peakSnapshot]

	mu          sync.Mutex
	pewma       []float64
	lastNs      []int64
	hasSample   []bool
	numObserved int
	sumPewma    float64
}

// NewPeakEWMAP2C constructs a Peak EWMA P2C policy.
func NewPeakEWMAP2C(n, d int, tauDecay, tauIdle time.Duration, tp TimeoutPolicy) (*PeakEWMAP2C, error) {
	if n < 1 || d < 1 || d > n {
		return nil, fmt.Errorf("invalid n=%d, d=%d", n, d)
	}
	if tauDecay <= 0 || tauIdle <= 0 {
		return nil, fmt.Errorf("tauDecay and tauIdle must be > 0")
	}
	if tp == "" {
		tp = TimeoutPenalize
	}
	p := &PeakEWMAP2C{
		n:           n,
		d:           d,
		tauDecaySec: tauDecay.Seconds(),
		tauIdleSec:  tauIdle.Seconds(),
		tp:          tp,
		pewma:       make([]float64, n),
		lastNs:      make([]int64, n),
		hasSample:   make([]bool, n),
	}
	p.snap.Store(&peakSnapshot{
		pewma:      make([]float64, n),
		lastNs:     make([]int64, n),
		hasSample:  make([]bool, n),
		defaultLat: 1.0,
	})
	return p, nil
}

// Pick samples d uniform candidates and chooses min(pewma_decayed * (Q_k + 1)).
func (p *PeakEWMAP2C) Pick(backends []*Backend, _ string) (int, int64) {
	if p.d == 1 {
		winner := rand.IntN(len(backends))
		q := backends[winner].InFlight.Add(1) - 1
		return winner, q
	}
	snap := p.snap.Load()
	nowNs := time.Now().UnixNano()

	var candBuf [16]int
	var costBuf [16]float64
	candsSlice := candBuf[:p.d]
	costsSlice := costBuf[:p.d]
	if p.d > len(candBuf) {
		candsSlice = make([]int, p.d)
		costsSlice = make([]float64, p.d)
	}
	cands := sampleUniformWithoutReplacement(len(backends), p.d, candsSlice)
	for i, c := range cands {
		var lat float64
		if snap.hasSample[c] {
			dtIdle := float64(nowNs-snap.lastNs[c]) * 1e-9
			if dtIdle < 0 {
				dtIdle = 0
			}
			lat = math.Max(1e-9, snap.pewma[c]*math.Exp(-dtIdle/p.tauIdleSec))
		} else {
			lat = math.Max(1e-9, snap.defaultLat)
		}
		q := backends[c].InFlight.Load()
		costsSlice[i] = lat * float64(q+1)
	}
	winner := pickMinCost(cands, costsSlice, 1e-12)
	q := backends[winner].InFlight.Add(1) - 1
	return winner, q
}

// Observe updates Peak EWMA on request completion.
func (p *PeakEWMAP2C) Observe(obs Observation) {
	ok, sampleDur := shouldRecordObservation(obs, p.tp)
	if !ok {
		return
	}
	rttSec := math.Max(1e-9, sampleDur.Seconds())
	nowNs := time.Now().UnixNano()

	p.mu.Lock()
	k := obs.BackendID
	if !p.hasSample[k] {
		p.hasSample[k] = true
		p.numObserved++
		p.pewma[k] = rttSec
		p.sumPewma += rttSec
		p.lastNs[k] = nowNs
	} else {
		oldVal := p.pewma[k]
		var newVal float64
		if rttSec > oldVal {
			newVal = rttSec
		} else {
			dt := float64(nowNs-p.lastNs[k]) * 1e-9
			if dt < 0 {
				dt = 0
			}
			w := math.Exp(-dt / p.tauDecaySec)
			newVal = w*oldVal + (1.0-w)*rttSec
		}
		p.pewma[k] = newVal
		p.sumPewma += newVal - oldVal
		p.lastNs[k] = nowNs
	}

	defLat := 1.0
	if p.numObserved > 0 {
		defLat = p.sumPewma / float64(p.numObserved)
	}
	nextSnap := &peakSnapshot{
		pewma:      append([]float64(nil), p.pewma...),
		lastNs:     append([]int64(nil), p.lastNs...),
		hasSample:  append([]bool(nil), p.hasSample...),
		defaultLat: defLat,
	}
	p.snap.Store(nextSnap)
	p.mu.Unlock()
}

type winSample struct {
	step int64
	y    float64
}

type serviceEstimator struct {
	n          int
	discount   float64
	ucbC       float64
	nFloor     float64
	windowSize int64

	meanS     []float64
	nEff      []float64
	hasSample []bool
	lastStep  []int64
	step      int64

	windows [][]winSample
	winSumS []float64
}

func newServiceEstimator(n int, discount, ucbC, nFloor float64, windowSize int) *serviceEstimator {
	e := &serviceEstimator{
		n:          n,
		discount:   discount,
		ucbC:       ucbC,
		nFloor:     nFloor,
		windowSize: int64(windowSize),
		meanS:      make([]float64, n),
		nEff:       make([]float64, n),
		hasSample:  make([]bool, n),
		lastStep:   make([]int64, n),
	}
	for i := 0; i < n; i++ {
		e.meanS[i] = 1.0
	}
	if windowSize > 0 {
		e.windows = make([][]winSample, n)
		e.winSumS = make([]float64, n)
	}
	return e
}

func (e *serviceEstimator) evictExpired(k int) {
	minStep := e.step - e.windowSize
	dq := e.windows[k]
	drop := 0
	for drop < len(dq) && dq[drop].step <= minStep {
		e.winSumS[k] -= dq[drop].y
		drop++
	}
	if drop > 0 {
		copy(dq, dq[drop:])
		dq = dq[:len(dq)-drop]
		e.windows[k] = dq
	}
	if len(dq) == 0 {
		e.winSumS[k] = 0
	}
	e.nEff[k] = float64(len(dq))
}

func (e *serviceEstimator) syncAll() {
	if e.windows != nil {
		for k := 0; k < e.n; k++ {
			e.evictExpired(k)
		}
		return
	}
	if e.discount >= 1.0 {
		return
	}
	for k := 0; k < e.n; k++ {
		if e.hasSample[k] && e.lastStep[k] < e.step {
			e.nEff[k] *= math.Pow(e.discount, float64(e.step-e.lastStep[k]))
			e.lastStep[k] = e.step
		}
	}
}

func (e *serviceEstimator) update(server int, y float64) {
	if y < 1e-12 {
		y = 1e-12
	}
	e.step++
	if e.windows != nil {
		e.windows[server] = append(e.windows[server], winSample{step: e.step, y: y})
		e.winSumS[server] += y
		e.hasSample[server] = true
		e.evictExpired(server)
		return
	}
	if !e.hasSample[server] {
		e.hasSample[server] = true
		e.meanS[server] = y
		e.nEff[server] = 1.0
	} else {
		decay := 1.0
		if e.discount < 1.0 {
			decay = math.Pow(e.discount, float64(e.step-e.lastStep[server]))
		}
		nOld := e.nEff[server] * decay
		nNew := nOld + 1.0
		e.meanS[server] = (nOld*e.meanS[server] + y) / nNew
		e.nEff[server] = nNew
	}
	e.lastStep[server] = e.step
}

func (e *serviceEstimator) estimates(useUCB bool) ([]float64, []float64) {
	n := e.n
	muHat := make([]float64, n)
	scores := make([]float64, n)
	if e.step == 0 {
		for i := 0; i < n; i++ {
			muHat[i] = 1.0
			scores[i] = 1.0
		}
		return muHat, scores
	}

	e.syncAll()
	var totalNEff float64
	for _, nk := range e.nEff {
		totalNEff += nk
	}
	logTerm := math.Log(math.Max(math.E, totalNEff))

	active := make([]bool, n)
	var sumActiveMu, maxActiveScore float64
	activeCount := 0

	for k := 0; k < n; k++ {
		nk := e.nEff[k]
		var sk float64
		if e.windows != nil {
			if nk <= 0 {
				continue
			}
			sk = math.Max(1e-12, e.winSumS[k]/nk)
		} else {
			if !e.hasSample[k] {
				continue
			}
			sk = math.Max(1e-12, e.meanS[k])
		}
		active[k] = true
		muK := 1.0 / sk
		scoreK := muK
		if useUCB {
			denom := math.Max(nk, e.nFloor)
			scoreK = muK * (1.0 + e.ucbC*math.Sqrt(logTerm/denom))
		}
		muHat[k] = muK
		scores[k] = scoreK
		sumActiveMu += muK
		if activeCount == 0 || scoreK > maxActiveScore {
			maxActiveScore = scoreK
		}
		activeCount++
	}

	if activeCount == 0 {
		for i := 0; i < n; i++ {
			muHat[i] = 1.0
			scores[i] = 1.0
		}
		return muHat, scores
	}

	if activeCount < n {
		meanActiveMu := sumActiveMu / float64(activeCount)
		inactiveRadius := e.ucbC * math.Sqrt(logTerm/e.nFloor)
		for k := 0; k < n; k++ {
			if active[k] {
				continue
			}
			muHat[k] = meanActiveMu
			if !useUCB {
				scores[k] = meanActiveMu
			} else {
				base := meanActiveMu * (1.0 + inactiveRadius)
				if !e.hasSample[k] && 2.0*maxActiveScore > base {
					scores[k] = 2.0 * maxActiveScore
				} else {
					scores[k] = base
				}
			}
		}
	}

	return muHat, scores
}

// BGP2CConfig parameterizes Two-Stage Bandit-Guided Power-of-d-Choices.
type BGP2CConfig struct {
	N             int
	D             int
	Gamma         float64
	Discount      float64
	WindowSize    int // 0 -> Discounted (D-UCB), >0 -> Sliding-Window (SW-UCB)
	UseUCB        bool
	UCBC          float64
	NFloor        float64
	RouteAware    bool
	TimeoutPolicy TimeoutPolicy
}

type bgSnapshot struct {
	probs []float64
	muHat []float64
}

// BGP2C implements Two-Stage Bandit-Guided Power-of-d-Choices.
type BGP2C struct {
	cfg        BGP2CConfig
	globalSnap atomic.Pointer[bgSnapshot]
	routeSnaps atomic.Pointer[map[string]*bgSnapshot]

	mu        sync.Mutex
	globalEst *serviceEstimator
	routeEsts map[string]*serviceEstimator
}

// NewBGP2C validates configuration and constructs a BG-P2C policy.
func NewBGP2C(cfg BGP2CConfig) (*BGP2C, error) {
	if cfg.N < 1 || cfg.D < 1 || cfg.D > cfg.N {
		return nil, fmt.Errorf("invalid N=%d, D=%d", cfg.N, cfg.D)
	}
	if cfg.Gamma < 0 || cfg.Gamma > 1 || math.IsNaN(cfg.Gamma) {
		return nil, fmt.Errorf("Gamma must be in [0, 1], got %v", cfg.Gamma)
	}
	if cfg.Discount <= 0 || cfg.Discount > 1 || math.IsNaN(cfg.Discount) {
		return nil, fmt.Errorf("Discount must be in (0, 1], got %v", cfg.Discount)
	}
	if cfg.WindowSize < 0 {
		return nil, fmt.Errorf("WindowSize must be >= 0, got %d", cfg.WindowSize)
	}
	if cfg.UCBC < 0 || cfg.NFloor <= 0 {
		return nil, fmt.Errorf("UCBC must be >= 0 and NFloor > 0")
	}
	if cfg.TimeoutPolicy == "" {
		cfg.TimeoutPolicy = TimeoutPenalize
	}

	initProbs := make([]float64, cfg.N)
	initMu := make([]float64, cfg.N)
	for i := 0; i < cfg.N; i++ {
		initProbs[i] = 1.0 / float64(cfg.N)
		initMu[i] = 1.0
	}
	p := &BGP2C{
		cfg:       cfg,
		globalEst: newServiceEstimator(cfg.N, cfg.Discount, cfg.UCBC, cfg.NFloor, cfg.WindowSize),
	}
	p.globalSnap.Store(&bgSnapshot{probs: initProbs, muHat: initMu})
	if cfg.RouteAware {
		p.routeEsts = make(map[string]*serviceEstimator)
		empty := make(map[string]*bgSnapshot)
		p.routeSnaps.Store(&empty)
	}
	return p, nil
}

func (b *BGP2C) buildSnapshot(est *serviceEstimator) *bgSnapshot {
	muHat, scores := est.estimates(b.cfg.UseUCB)
	var sumScore float64
	for _, s := range scores {
		sumScore += s
	}
	probs := make([]float64, b.cfg.N)
	floor := b.cfg.Gamma / float64(b.cfg.N)
	for k, s := range scores {
		probs[k] = (1.0-b.cfg.Gamma)*(s/sumScore) + floor
	}
	return &bgSnapshot{probs: probs, muHat: muHat}
}

// Pick samples d candidates from Stage 1 snapshot and routes via Stage 2 point muHat.
func (b *BGP2C) Pick(backends []*Backend, route string) (int, int64) {
	var snap *bgSnapshot
	if b.cfg.RouteAware {
		if m := b.routeSnaps.Load(); m != nil {
			snap = (*m)[route]
		}
	}
	if snap == nil {
		snap = b.globalSnap.Load()
	}

	var candBuf [16]int
	candsSlice := candBuf[:b.cfg.D]
	if b.cfg.D > len(candBuf) {
		candsSlice = make([]int, b.cfg.D)
	}
	cands := sampleWeightedWithoutReplacement(snap.probs, b.cfg.D, candsSlice)
	if b.cfg.D == 1 {
		winner := cands[0]
		q := backends[winner].InFlight.Add(1) - 1
		return winner, q
	}

	var costBuf [16]float64
	costsSlice := costBuf[:b.cfg.D]
	if b.cfg.D > len(costBuf) {
		costsSlice = make([]float64, b.cfg.D)
	}
	for i, c := range cands {
		q := backends[c].InFlight.Load()
		costsSlice[i] = float64(q+1) / snap.muHat[c]
	}
	winner := pickMinCost(cands, costsSlice, 1e-12)
	q := backends[winner].InFlight.Add(1) - 1
	return winner, q
}

// Observe updates capacity estimates using Regime B proxy (or ServiceTime if Regime A).
func (b *BGP2C) Observe(obs Observation) {
	ok, sampleDur := shouldRecordObservation(obs, b.cfg.TimeoutPolicy)
	if !ok {
		return
	}
	var y float64
	if obs.ServiceTime > 0 {
		y = obs.ServiceTime.Seconds()
	} else {
		y = sampleDur.Seconds() / float64(obs.QAtDispatch+1)
	}

	b.mu.Lock()
	b.globalEst.update(obs.BackendID, y)
	b.globalSnap.Store(b.buildSnapshot(b.globalEst))

	if b.cfg.RouteAware {
		est, exists := b.routeEsts[obs.Route]
		if !exists {
			est = newServiceEstimator(b.cfg.N, b.cfg.Discount, b.cfg.UCBC, b.cfg.NFloor, b.cfg.WindowSize)
			b.routeEsts[obs.Route] = est
		}
		est.update(obs.BackendID, y)
		oldMap := b.routeSnaps.Load()
		newMap := make(map[string]*bgSnapshot, len(*oldMap)+1)
		for k, v := range *oldMap {
			newMap[k] = v
		}
		newMap[obs.Route] = b.buildSnapshot(est)
		b.routeSnaps.Store(&newMap)
	}
	b.mu.Unlock()
}

// EstimatedRates returns current point estimates mu_hat (for tests and diagnostics).
func (b *BGP2C) EstimatedRates(route string) []float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cfg.RouteAware && route != "" {
		if est, ok := b.routeEsts[route]; ok {
			muHat, _ := est.estimates(false)
			return muHat
		}
	}
	muHat, _ := b.globalEst.estimates(false)
	return muHat
}
