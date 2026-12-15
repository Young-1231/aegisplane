package core

import "math"

type HibernateConfig struct {
	SnapCostUSD      float64 // C_snap [USD]
	RestoreCostUSD   float64 // C_restore [USD]
	LatencyWeightUSD float64 // lambda [USD/s]
	MemRateUSDPerGBS float64 // c_mem [USD/(GB*s)]
	HighUtilEnter    float64 // 0.78 -> phi = 2.0
	HighUtilExit     float64 // 0.65 -> phi = 1.0
	HighUtilPhi      float64 // 2.0
	IdleMultiplier   float64 // 1.3 (trigger WARM_LOCAL when expectedIdle > 1.3 * T1*)
	ColdThresholdSec float64 // T2* [s] for WARM_LOCAL -> COLD_REMOTE
	BtrfsHighWater   float64 // 0.80 -> trigger WARM_LOCAL -> COLD_REMOTE
}

type HibernateInput struct {
	CurrentState     ActorState
	MemGB            float64
	RestoreSec       float64 // L_restore [s]
	PrefetchOverlapS float64 // W_overlap [s]
	QueueWaitSec     float64 // W_q [s] from router
	ExpectedIdleSec  float64 // W_idle [s]
	WarmAgeSec       float64 // elapsed in WARM_LOCAL [s]
	PoolUtil         float64 // [0, 1]
	BtrfsUtil        float64 // [0, 1]
}

type HibernateDecision struct {
	Action       string  // "KEEP_HOT" | "SUPPRESS_QUEUE" | "DEMOTE_WARM" | "DEMOTE_COLD"
	BreakEvenS   float64 // T1* [s]
	HighPressure bool
}

type HysteresisController struct {
	cfg          HibernateConfig
	highPressure bool
}

func DefaultHibernateConfig() HibernateConfig {
	return HibernateConfig{
		SnapCostUSD:      0.0001,
		RestoreCostUSD:   0.0001,
		LatencyWeightUSD: 0.0001,
		MemRateUSDPerGBS: 0.00001,
		HighUtilEnter:    0.78,
		HighUtilExit:     0.65,
		HighUtilPhi:      2,
		IdleMultiplier:   1.3,
		ColdThresholdSec: 3600,
		BtrfsHighWater:   0.80,
	}
}

func NewHysteresisController(cfg HibernateConfig) *HysteresisController {
	return &HysteresisController{cfg: cfg}
}

func (h *HysteresisController) Phi(poolUtil float64) float64 {
	if poolUtil > h.cfg.HighUtilEnter {
		h.highPressure = true
	}
	if poolUtil < h.cfg.HighUtilExit {
		h.highPressure = false
	}
	if h.highPressure {
		return h.cfg.HighUtilPhi
	}
	return 1
}

func (h *HysteresisController) BreakEvenSec(memGB, restoreSec, overlapSec, poolUtil float64) float64 {
	cost := h.cfg.SnapCostUSD + h.cfg.RestoreCostUSD + h.cfg.LatencyWeightUSD*math.Max(0, restoreSec-overlapSec)
	return cost / (h.cfg.MemRateUSDPerGBS * memGB * h.Phi(poolUtil))
}

func (h *HysteresisController) Decide(in HibernateInput) HibernateDecision {
	threshold := h.BreakEvenSec(in.MemGB, in.RestoreSec, in.PrefetchOverlapS, in.PoolUtil)
	d := HibernateDecision{Action: "KEEP_HOT", BreakEvenS: threshold, HighPressure: h.highPressure}
	switch {
	case in.CurrentState == StateWarmLocal && (in.WarmAgeSec > h.cfg.ColdThresholdSec || in.BtrfsUtil > h.cfg.BtrfsHighWater):
		d.Action = "DEMOTE_COLD"
	case in.CurrentState == StateHotActive && in.QueueWaitSec > 0 && in.QueueWaitSec < threshold:
		d.Action = "SUPPRESS_QUEUE"
	case in.CurrentState == StateHotActive && in.ExpectedIdleSec > h.cfg.IdleMultiplier*threshold:
		d.Action = "DEMOTE_WARM"
	}
	return d
}
