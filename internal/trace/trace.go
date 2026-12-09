package trace

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// RequestSpec defines one pre-generated open-loop arrival for CRN replay.
type RequestSpec struct {
	ID        int
	Offset    time.Duration
	WorkUnits float64
	Route     string
}

// Config parameterizes deterministic CRN trace generation.
type Config struct {
	NJobs         int
	LambdaVirtual float64
	UnitDuration  time.Duration
	Seed          uint64
	Dist          string  // "exp", "pareto", or "mixed"
	ParetoAlpha   float64 // > 1.0 when Dist == "pareto"
}

// Generate returns deterministic open-loop arrival offsets, unit-mean work, and routes.
func Generate(cfg Config) ([]RequestSpec, error) {
	if cfg.NJobs < 1 {
		return nil, fmt.Errorf("NJobs must be >= 1, got %d", cfg.NJobs)
	}
	if cfg.LambdaVirtual <= 0 || math.IsNaN(cfg.LambdaVirtual) || math.IsInf(cfg.LambdaVirtual, 0) {
		return nil, fmt.Errorf("LambdaVirtual must be finite and > 0, got %v", cfg.LambdaVirtual)
	}
	if cfg.UnitDuration <= 0 {
		return nil, fmt.Errorf("UnitDuration must be > 0, got %v", cfg.UnitDuration)
	}
	dist := cfg.Dist
	if dist == "" {
		dist = "exp"
	}
	alpha := cfg.ParetoAlpha
	if dist == "pareto" {
		if alpha == 0 {
			alpha = 2.1
		}
		if alpha <= 1.0 || math.IsNaN(alpha) || math.IsInf(alpha, 0) {
			return nil, fmt.Errorf("ParetoAlpha must be finite and > 1.0, got %v", alpha)
		}
	}

	arrivalRNG := rand.New(rand.NewPCG(cfg.Seed, 1))
	workRNG := rand.New(rand.NewPCG(cfg.Seed, 2))
	routeRNG := rand.New(rand.NewPCG(cfg.Seed, 3))

	meanInterNs := float64(cfg.UnitDuration.Nanoseconds()) / cfg.LambdaVirtual
	xm := (alpha - 1.0) / alpha

	specs := make([]RequestSpec, cfg.NJobs)
	var cumNs float64

	for i := 0; i < cfg.NJobs; i++ {
		cumNs += arrivalRNG.ExpFloat64() * meanInterNs

		var work float64
		var route string
		switch dist {
		case "exp":
			work = workRNG.ExpFloat64()
			route = "/work"
		case "pareto":
			u := workRNG.Float64()
			if u >= 1.0-1e-15 {
				u = 1.0 - 1e-15
			}
			work = xm * math.Pow(1.0-u, -1.0/alpha)
			route = "/work"
		case "mixed":
			if routeRNG.Float64() < 0.8 {
				route = "/fast"
				work = 0.5 * workRNG.ExpFloat64()
			} else {
				route = "/heavy"
				work = 3.0 * workRNG.ExpFloat64()
			}
		default:
			return nil, fmt.Errorf("unknown Dist %q (expected exp, pareto, or mixed)", dist)
		}

		specs[i] = RequestSpec{
			ID:        i,
			Offset:    time.Duration(cumNs),
			WorkUnits: work,
			Route:     route,
		}
	}

	return specs, nil
}
