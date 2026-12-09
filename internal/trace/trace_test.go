package trace

import (
	"testing"
	"time"
)

func TestGenerateDeterminism(t *testing.T) {
	cfg := Config{
		NJobs:         1000,
		LambdaVirtual: 6.08,
		UnitDuration:  20 * time.Millisecond,
		Seed:          42,
		Dist:          "mixed",
	}
	a, err := Generate(cfg)
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	b, err := Generate(cfg)
	if err != nil {
		t.Fatalf("Generate repeat failed: %v", err)
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("mismatch at %d: %+v vs %+v", i, a[i], b[i])
		}
	}
}

func TestWorkDistributions(t *testing.T) {
	const nJobs = 50_000
	for _, dist := range []string{"exp", "pareto", "mixed"} {
		specs, err := Generate(Config{
			NJobs:         nJobs,
			LambdaVirtual: 6.0,
			UnitDuration:  20 * time.Millisecond,
			Seed:          7,
			Dist:          dist,
			ParetoAlpha:   2.1,
		})
		if err != nil {
			t.Fatalf("dist %s failed: %v", dist, err)
		}

		var sum, sumSq float64
		var fastCount, heavyCount int
		for _, s := range specs {
			sum += s.WorkUnits
			sumSq += s.WorkUnits * s.WorkUnits
			switch s.Route {
			case "/fast":
				fastCount++
			case "/heavy":
				heavyCount++
			}
		}
		mean := sum / nJobs
		if mean < 0.95 || mean > 1.05 {
			t.Fatalf("dist %s mean=%v outside [0.95, 1.05]", dist, mean)
		}
		if dist == "mixed" {
			fastFrac := float64(fastCount) / nJobs
			if fastFrac < 0.785 || fastFrac > 0.815 || fastCount+heavyCount != nJobs {
				t.Fatalf("unexpected mixed route counts fast=%d heavy=%d", fastCount, heavyCount)
			}
			variance := (sumSq / nJobs) - mean*mean
			cv2 := variance / (mean * mean)
			if cv2 < 2.6 || cv2 > 3.4 {
				t.Fatalf("mixed CV^2=%v outside [2.6, 3.4]", cv2)
			}
		}
	}
}

func TestInvalidConfigs(t *testing.T) {
	valid := Config{NJobs: 10, LambdaVirtual: 1.0, UnitDuration: time.Millisecond, Dist: "exp"}
	if _, err := Generate(valid); err != nil {
		t.Fatalf("valid config errored: %v", err)
	}
	badAlpha := valid
	badAlpha.Dist = "pareto"
	badAlpha.ParetoAlpha = 1.0
	if _, err := Generate(badAlpha); err == nil {
		t.Fatal("expected error for ParetoAlpha <= 1.0")
	}
	badDist := valid
	badDist.Dist = "bogus"
	if _, err := Generate(badDist); err == nil {
		t.Fatal("expected error for bogus dist")
	}
}
