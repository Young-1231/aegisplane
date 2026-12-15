package router

import "time"

type Policy struct {
	PauseThreshold       float64
	SpillThreshold       float64
	ResumeCeiling        float64
	DecayTau             time.Duration
	MaxDecayBoost        float64
	MaxBranches          int
	GroupActiveSemaphore int
	NonToolRetention     time.Duration
	ToolRetention        time.Duration
	AbortDrainTimeout    time.Duration
	HeadroomFrac         float64
	TenantTokenQuota     int
}

func DefaultPolicy() Policy {
	return Policy{
		PauseThreshold:       .95,
		SpillThreshold:       .85,
		ResumeCeiling:        .80,
		DecayTau:             30 * time.Second,
		MaxDecayBoost:        32,
		MaxBranches:          8,
		GroupActiveSemaphore: 8,
		NonToolRetention:     300 * time.Second,
		ToolRetention:        3600 * time.Second,
		AbortDrainTimeout:    2 * time.Second,
		HeadroomFrac:         .05,
		TenantTokenQuota:     128_000,
	}
}
