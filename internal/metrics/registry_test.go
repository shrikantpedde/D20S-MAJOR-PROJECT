package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func withIsolatedPromDefaults(t *testing.T) {
	t.Helper()
	oldReg := prometheus.DefaultRegisterer
	oldGather := prometheus.DefaultGatherer

	reg := prometheus.NewRegistry()
	prometheus.DefaultRegisterer = reg
	prometheus.DefaultGatherer = reg

	t.Cleanup(func() {
		prometheus.DefaultRegisterer = oldReg
		prometheus.DefaultGatherer = oldGather
	})
}

func TestRegistryCollectorsTrackValues(t *testing.T) {
	withIsolatedPromDefaults(t)
	r := NewRegistry()

	r.PhiGauge().WithLabelValues("node-1", "node-2").Set(1.23)
	r.NodeStatusGauge().WithLabelValues("node-1", "node-2").Set(2)
	r.TaskCountGauge().WithLabelValues("node-1").Set(7)
	r.GossipRoundsCounter().WithLabelValues("node-1").Add(3)
	r.ReassignmentsCounter().WithLabelValues("node-1").Inc()

	if got := testutil.ToFloat64(r.PhiGauge().WithLabelValues("node-1", "node-2")); got != 1.23 {
		t.Fatalf("unexpected phi gauge value: %v", got)
	}
	if got := testutil.ToFloat64(r.NodeStatusGauge().WithLabelValues("node-1", "node-2")); got != 2 {
		t.Fatalf("unexpected node status gauge value: %v", got)
	}
	if got := testutil.ToFloat64(r.TaskCountGauge().WithLabelValues("node-1")); got != 7 {
		t.Fatalf("unexpected task count gauge value: %v", got)
	}
	if got := testutil.ToFloat64(r.GossipRoundsCounter().WithLabelValues("node-1")); got != 3 {
		t.Fatalf("unexpected gossip rounds counter value: %v", got)
	}
	if got := testutil.ToFloat64(r.ReassignmentsCounter().WithLabelValues("node-1")); got != 1 {
		t.Fatalf("unexpected reassignments counter value: %v", got)
	}
}

func TestHandlerExposesMetricsEndpoint(t *testing.T) {
	withIsolatedPromDefaults(t)
	r := NewRegistry()
	r.PhiGauge().WithLabelValues("node-1", "node-2").Set(0.5)
	r.NodeStatusGauge().WithLabelValues("node-1", "node-2").Set(0)
	r.TaskCountGauge().WithLabelValues("node-1").Set(2)
	r.GossipRoundsCounter().WithLabelValues("node-1").Inc()
	r.ReassignmentsCounter().WithLabelValues("node-1").Inc()

	rr := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/metrics", nil)
	r.Handler().ServeHTTP(rr, req)

	if rr.Code != 200 {
		t.Fatalf("expected HTTP 200, got %d", rr.Code)
	}

	body, err := io.ReadAll(rr.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	text := string(body)
	for _, key := range []string{
		"d2os_phi_value",
		"d2os_node_status",
		"d2os_task_count",
		"d2os_gossip_rounds_total",
		"d2os_reassignments_total",
	} {
		if !strings.Contains(text, key) {
			t.Fatalf("metrics output missing key %q", key)
		}
	}
}
