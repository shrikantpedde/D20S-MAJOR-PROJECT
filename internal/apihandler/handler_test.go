package apihandler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/d2os/d2os/internal/eventstore"
	"github.com/d2os/d2os/internal/failuredetector"
	"github.com/d2os/d2os/internal/membership"
	"github.com/d2os/d2os/internal/taskmanager"
	"github.com/d2os/d2os/pkg/hash"
)

type raftCommitterMock struct {
	entries []membership.MembershipEntry
}

func (r *raftCommitterMock) Propose(entry membership.MembershipEntry) error {
	r.entries = append(r.entries, entry)
	return nil
}

func newTestHandler(t *testing.T) *Handler {
	t.Helper()
	return newTestHandlerWithPeers(t, nil)
}

func newTestHandlerWithPeers(t *testing.T, peers []string) *Handler {
	t.Helper()

	rm := &raftCommitterMock{}
	mm := membership.NewManager(membership.Config{
		SelfID:      "node-1",
		SelfAddress: "0.0.0.0:50051",
	}, rm)
	det := failuredetector.New(failuredetector.Config{
		WindowSize:    20,
		BaseThreshold: 8.0,
		SensitivityK:  1.0,
	})

	ring := hash.NewRing(20)
	ring.AddNode("node-1", 1.0)
	tm := taskmanager.NewManager(taskmanager.Config{
		SelfID:             "node-1",
		TTL:                30 * time.Second,
		ClockSkewTolerance: 500 * time.Millisecond,
		LoadThreshold:      0.8,
	}, ring, nil)

	return New(
		mm,
		det,
		tm,
		eventstore.New(50),
		"node-1",
		fstest.MapFS{"index.html": &fstest.MapFile{Data: []byte("ok")}},
		peers,
	)
}

func TestHandleClusterSelfOnlyReturnsSingleSelfNode(t *testing.T) {
	h := newTestHandler(t)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/cluster?self_only=1", nil)

	h.handleCluster(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var cv ClusterView
	if err := json.NewDecoder(rr.Body).Decode(&cv); err != nil {
		t.Fatalf("decode cluster view: %v", err)
	}
	if cv.SelfID != "node-1" {
		t.Fatalf("unexpected self id: %s", cv.SelfID)
	}
	if len(cv.Nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(cv.Nodes))
	}
	if !cv.Nodes[0].IsSelf || cv.Nodes[0].NodeID != "node-1" {
		t.Fatalf("unexpected node payload: %+v", cv.Nodes[0])
	}
}

func TestHandleTasksValidationAndSubmit(t *testing.T) {
	h := newTestHandler(t)

	// Method not allowed
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	h.handleTasks(rr, req)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for GET, got %d", rr.Code)
	}

	// Invalid JSON
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/tasks", strings.NewReader("{bad json"))
	h.handleTasks(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid JSON, got %d", rr.Code)
	}

	// Missing task_id
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/tasks", strings.NewReader(`{"payload":"x"}`))
	h.handleTasks(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing task_id, got %d", rr.Code)
	}

	// Valid submit
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/tasks", strings.NewReader(`{"task_id":"task-1","payload":"hello"}`))
	h.handleTasks(rr, req)
	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201 for valid submit, got %d", rr.Code)
	}

	var resp TaskSubmitResponse
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode submit response: %v", err)
	}
	if resp.TaskID != "task-1" || resp.OwnerNodeID != "node-1" {
		t.Fatalf("unexpected submit response: %+v", resp)
	}
}

func TestHandleEventsReturnsNewestFirst(t *testing.T) {
	h := newTestHandler(t)
	h.events.Add("E1", "node-1", "d1")
	h.events.Add("E2", "node-1", "d2")

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/events", nil)
	h.handleEvents(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var events []eventstore.Event
	if err := json.NewDecoder(rr.Body).Decode(&events); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[0].Type != "E2" || events[1].Type != "E1" {
		t.Fatalf("expected newest-first order, got %+v", events)
	}
}

func TestHandleClusterIncludesUnreachableConfiguredPeer(t *testing.T) {
	h := newTestHandlerWithPeers(t, []string{"d2os-node-2:50051"})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/cluster", nil)
	h.handleCluster(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var cv ClusterView
	if err := json.NewDecoder(rr.Body).Decode(&cv); err != nil {
		t.Fatalf("decode cluster view: %v", err)
	}

	found := false
	for _, n := range cv.Nodes {
		if n.NodeID == "node-2" {
			found = true
			if n.Status != failuredetector.StatusSuspected.String() {
				t.Fatalf("expected node-2 suspected when peer fetch fails, got %q", n.Status)
			}
		}
	}
	if !found {
		t.Fatal("expected unreachable configured peer node-2 to be present")
	}
}

func TestHandleClusterShowsDeadWhenDetectorDeadAndPeerUnreachable(t *testing.T) {
	h := newTestHandlerWithPeers(t, []string{"d2os-node-2:50051"})
	h.detector.MarkDead("node-2")

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/cluster", nil)
	h.handleCluster(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	var cv ClusterView
	if err := json.NewDecoder(rr.Body).Decode(&cv); err != nil {
		t.Fatalf("decode cluster view: %v", err)
	}

	for _, n := range cv.Nodes {
		if n.NodeID == "node-2" {
			if n.Status != failuredetector.StatusDead.String() {
				t.Fatalf("expected node-2 dead when detector is dead, got %q", n.Status)
			}
			return
		}
	}
	t.Fatal("expected node-2 to be present in aggregated response")
}
