package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry groups Prometheus collectors used by D2OS.
type Registry struct {
	phiGauge          *prometheus.GaugeVec
	nodeStatusGauge   *prometheus.GaugeVec
	taskCountGauge    *prometheus.GaugeVec
	gossipRoundsTotal *prometheus.CounterVec
	reassignments     *prometheus.CounterVec
}

// NewRegistry registers and returns all required collectors.
func NewRegistry() *Registry {
	r := &Registry{
		phiGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "d2os_phi_value",
			Help: "Current phi accrual value for peer liveness evaluation.",
		}, []string{"node_id", "peer_id"}),
		nodeStatusGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "d2os_node_status",
			Help: "Current node status encoded as 0=alive,1=suspected,2=dead.",
		}, []string{"node_id", "peer_id"}),
		taskCountGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "d2os_task_count",
			Help: "Current number of tasks owned by a node.",
		}, []string{"node_id"}),
		gossipRoundsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "d2os_gossip_rounds_total",
			Help: "Total gossip rounds executed by a node.",
		}, []string{"node_id"}),
		reassignments: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "d2os_reassignments_total",
			Help: "Total task reassignments performed by a node.",
		}, []string{"node_id"}),
	}
	prometheus.MustRegister(r.phiGauge, r.nodeStatusGauge, r.taskCountGauge, r.gossipRoundsTotal, r.reassignments)
	return r
}

// PhiGauge returns the phi metric collector.
func (r *Registry) PhiGauge() *prometheus.GaugeVec { return r.phiGauge }

// NodeStatusGauge returns the node status collector.
func (r *Registry) NodeStatusGauge() *prometheus.GaugeVec { return r.nodeStatusGauge }

// TaskCountGauge returns the task count collector.
func (r *Registry) TaskCountGauge() *prometheus.GaugeVec { return r.taskCountGauge }

// GossipRoundsCounter returns gossip rounds counter collector.
func (r *Registry) GossipRoundsCounter() *prometheus.CounterVec { return r.gossipRoundsTotal }

// ReassignmentsCounter returns task reassignment counter collector.
func (r *Registry) ReassignmentsCounter() *prometheus.CounterVec { return r.reassignments }

// Handler returns the Prometheus scrape handler.
func (r *Registry) Handler() http.Handler { return promhttp.Handler() }
