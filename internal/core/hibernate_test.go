package core

import (
	"math/rand"
	"testing"
)

func TestHibernateDimensionalBreakEvenAndHysteresis(t *testing.T) {
	cfg := DefaultHibernateConfig()
	cfg.SnapCostUSD, cfg.RestoreCostUSD = 1, 2
	cfg.LatencyWeightUSD, cfg.MemRateUSDPerGBS = 0.5, 0.25
	h := NewHysteresisController(cfg)
	// (1 + 2 + 0.5 * (6 - 2)) USD / (0.25 * 4) USD/s = 5 s.
	if got := h.BreakEvenSec(4, 6, 2, 0.5); got != 5 {
		t.Fatalf("break-even = %v s, want 5", got)
	}
	if got := h.BreakEvenSec(4, 6, 10, 0.5); got != 3 {
		t.Fatalf("fully overlapped restore = %v s, want 3", got)
	}
	if got := h.BreakEvenSec(4, 6, 2, 0.79); got != 2.5 {
		t.Fatalf("high-pressure break-even = %v s, want 2.5", got)
	}
	rng := rand.New(rand.NewSource(42))
	for _, stage := range []struct{ enter, want float64 }{{0.79, 2}, {0.64, 1}} {
		if got := h.Phi(stage.enter); got != stage.want {
			t.Fatalf("phi(%v) = %v", stage.enter, got)
		}
		for i := 0; i < 1000; i++ {
			u := 0.65 + rng.Float64()*0.13
			if got := h.Phi(u); got != stage.want {
				t.Fatalf("sample %d at %v changed phi to %v", i, u, got)
			}
		}
		if h.Phi(0.65) != stage.want || h.Phi(0.78) != stage.want {
			t.Fatal("pressure changed at a band endpoint")
		}
	}
	in := HibernateInput{CurrentState: StateHotActive, MemGB: 4, RestoreSec: 6, PrefetchOverlapS: 2, ExpectedIdleSec: 7, QueueWaitSec: 4}
	check := func(want string) {
		t.Helper()
		if got := h.Decide(in); got.Action != want {
			t.Fatalf("decision %+v for %+v, want %s", got, in, want)
		}
	}
	check("SUPPRESS_QUEUE")
	in.QueueWaitSec = 0
	check("DEMOTE_WARM")
	in.QueueWaitSec = 5
	check("DEMOTE_WARM")
	in.ExpectedIdleSec = 6.5
	check("KEEP_HOT")
	in.CurrentState = StateWarmLocal
	in.WarmAgeSec = cfg.ColdThresholdSec + 1
	check("DEMOTE_COLD")
	in.WarmAgeSec, in.BtrfsUtil = 0, 0.81
	check("DEMOTE_COLD")
}
