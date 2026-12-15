package obs

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry         *prometheus.Registry
	fenceRejections  *prometheus.CounterVec
	egress           *prometheus.CounterVec
	suspend          *prometheus.HistogramVec
	restore          *prometheus.HistogramVec
	kvHitRatio       *prometheus.GaugeVec
	estUSDPer1kSteps *prometheus.GaugeVec
	controlLeader    prometheus.Gauge
}

func NewMetrics() *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry()}
	m.fenceRejections = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "aegis_fence_rejections_total",
		Help: "Fence rejections by component.",
	}, []string{"component"})
	m.egress = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "aegis_egress_total",
		Help: "Egress operations by class and outcome.",
	}, []string{"class", "outcome"})
	m.suspend = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "aegis_suspend_seconds",
		Help: "Suspend duration by tier and result.",
	}, []string{"tier", "result"})
	m.restore = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "aegis_restore_seconds",
		Help: "Restore duration by tier, prewake state, and metric.",
	}, []string{"tier", "prewoke", "metric"})
	m.kvHitRatio = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "aegis_kv_hit_ratio",
		Help: "KV cache hit ratio by phase.",
	}, []string{"phase"})
	m.estUSDPer1kSteps = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "aegis_est_usd_per_1k_steps",
		Help: "Estimated USD per 1,000 steps by policy.",
	}, []string{"policy"})
	m.controlLeader = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "aegis_control_is_leader",
		Help: "1 when this control replica holds the background leader lease, 0 otherwise.",
	})
	m.registry.MustRegister(m.fenceRejections, m.egress, m.suspend, m.restore, m.kvHitRatio, m.estUSDPer1kSteps, m.controlLeader)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) IncFenceRejection(component string) {
	m.fenceRejections.WithLabelValues(component).Inc()
}

func (m *Metrics) IncEgress(class, outcome string) {
	m.egress.WithLabelValues(class, outcome).Inc()
}

func (m *Metrics) ObserveSuspend(tier, result string, seconds float64) {
	m.suspend.WithLabelValues(tier, result).Observe(seconds)
}

func (m *Metrics) ObserveRestore(tier string, prewoke bool, metric string, seconds float64) {
	m.restore.WithLabelValues(tier, strconv.FormatBool(prewoke), metric).Observe(seconds)
}

func (m *Metrics) SetKVHitRatio(phase string, ratio float64) {
	m.kvHitRatio.WithLabelValues(phase).Set(ratio)
}

func (m *Metrics) SetEstUSDPer1kSteps(policy string, usd float64) {
	m.estUSDPer1kSteps.WithLabelValues(policy).Set(usd)
}

func (m *Metrics) SetControlLeader(leading bool) {
	if m == nil {
		return
	}
	if leading {
		m.controlLeader.Set(1)
	} else {
		m.controlLeader.Set(0)
	}
}
