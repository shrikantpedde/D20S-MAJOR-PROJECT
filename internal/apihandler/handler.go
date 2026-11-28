package apihandler

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	taskpb "github.com/d2os/d2os/gen/task"
	"github.com/d2os/d2os/internal/eventstore"
	"github.com/d2os/d2os/internal/failuredetector"
	"github.com/d2os/d2os/internal/membership"
	"github.com/d2os/d2os/internal/taskmanager"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// NodeView is the JSON representation of a node for the API.
type NodeView struct {
	NodeID       string  `json:"node_id"`
	DisplayName  string  `json:"display_name"`
	Address      string  `json:"address"`
	Status       string  `json:"status"`
	PhiValue     float64 `json:"phi_value"`
	TaskCount    int     `json:"task_count"`
	RingPosition float64 `json:"ring_position"`
	IsSelf       bool    `json:"is_self"`
}

// ClusterView is the full cluster state response.
type ClusterView struct {
	SelfID string     `json:"self_id"`
	Nodes  []NodeView `json:"nodes"`
}

// TaskSubmitRequest is the incoming task submission body.
type TaskSubmitRequest struct {
	TaskID  string `json:"task_id"`
	Payload string `json:"payload"`
}

// TaskSubmitResponse is returned after task submission.
type TaskSubmitResponse struct {
	TaskID      string `json:"task_id"`
	OwnerNodeID string `json:"owner_node_id"`
	LeaseExpiry int64  `json:"lease_expires_unix_ms"`
	Nonce       uint64 `json:"nonce"`
}

// TaskReplicaRequest is an internal payload backup sent between cluster nodes.
type TaskReplicaRequest struct {
	TaskID               string `json:"task_id"`
	Payload              []byte `json:"payload"`
	OwnerNodeID          string `json:"owner_node_id"`
	LeaseExpiresUnixNano int64  `json:"lease_expires_unix_nano"`
	Nonce                uint64 `json:"nonce"`
}

type OwnedTask struct {
	TaskID      string `json:"task_id"`
	OwnerNodeID string `json:"owner_node_id"`
}

type TaskOwnershipView struct {
	SelfID string      `json:"self_id"`
	Tasks  []OwnedTask `json:"tasks"`
}

// Handler serves the /api/* endpoints.
type Handler struct {
	membership *membership.Manager
	detector   *failuredetector.Detector
	taskMgr    *taskmanager.Manager
	events     *eventstore.Store
	selfID     string
	staticFS   fs.FS
	peerAddrs  []string // gRPC peer addresses, e.g. d2os-node-2:50051
	probeNode  func(address string) (string, error)

	nodeMutationMu       sync.Mutex
	pendingNodeMutations map[string]pendingNodeMutation
}

// New creates a new API handler.
func New(
	membership *membership.Manager,
	detector *failuredetector.Detector,
	taskMgr *taskmanager.Manager,
	events *eventstore.Store,
	selfID string,
	staticFS fs.FS,
	peerAddrs []string,
) *Handler {
	return &Handler{
		membership:            membership,
		detector:              detector,
		taskMgr:               taskMgr,
		events:                events,
		selfID:                selfID,
		staticFS:              staticFS,
		peerAddrs:             peerAddrs,
		probeNode:             probeNodeIdentity,
		pendingNodeMutations: make(map[string]pendingNodeMutation),
	}
}

// Register mounts API routes onto the given mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/api/cluster", h.handleCluster)
	mux.HandleFunc("/api/events", h.handleEvents)
	mux.HandleFunc("/api/tasks", h.handleTasks)
	mux.HandleFunc("/api/tasks/replica", h.handleTaskReplica)
	mux.HandleFunc("/api/nodes", h.handleNodes)
	mux.HandleFunc("/api/nodes/", h.handleNode)
	mux.Handle("/", http.FileServer(http.FS(h.staticFS)))
}

// ringPosition converts a node ID to a [0,1) position on the hash ring.
func ringPosition(nodeID string) float64 {
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(nodeID))
	return float64(hasher.Sum64()) / float64(math.MaxUint64)
}

// buildLocalView builds the NodeView for this node only.
func (h *Handler) buildLocalView() NodeView {
	node, _ := h.membership.GetNode(h.selfID)
	return NodeView{
		NodeID:       h.selfID,
		DisplayName:  node.DisplayName,
		Address:      h.addressForNode(h.selfID, h.membership.SelfAddress()),
		Status:       nodeStatusString(node),
		PhiValue:     0,
		TaskCount:    h.taskMgr.TaskCount(),
		RingPosition: ringPosition(h.selfID),
		IsSelf:       true,
	}
}

func (h *Handler) addressForNode(nodeID, address string) string {
	if isRoutableNodeAddress(address) {
		return address
	}
	if node, ok := h.membership.GetNode(nodeID); ok && isRoutableNodeAddress(node.Address) {
		return node.Address
	}
	if nodeID == h.selfID {
		selfAddress := address
		if node, ok := h.membership.GetNode(nodeID); ok && node.Address != "" {
			selfAddress = node.Address
		}
		if _, port, err := net.SplitHostPort(selfAddress); err == nil {
			// Compose exposes each node under this DNS name. A loopback address
			// would be unusable when other cluster nodes receive the JOIN entry.
			return net.JoinHostPort("d2os-"+nodeID, port)
		}
	}
	for _, peer := range h.peerAddrs {
		if peerNodeID(peer) == nodeID {
			return peer
		}
	}
	return address
}

func isRoutableNodeAddress(address string) bool {
	if !validNodeAddress(address) {
		return false
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil || strings.EqualFold(host, "localhost") {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return !ip.IsLoopback() && !ip.IsUnspecified()
	}
	return true
}

// fetchPeerView fetches /api/cluster from a peer and returns its self node view.
func fetchPeerView(addr string) (*NodeView, error) {
	// addr is a gRPC address; the node's dashboard listens on port 8080.
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	url := fmt.Sprintf("http://%s/api/cluster?self_only=1", net.JoinHostPort(host, "8080"))

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var cv ClusterView
	if err := json.Unmarshal(body, &cv); err != nil {
		return nil, err
	}
	for _, n := range cv.Nodes {
		if n.IsSelf {
			return &n, nil
		}
	}
	if len(cv.Nodes) > 0 {
		return &cv.Nodes[0], nil
	}
	return nil, fmt.Errorf("no nodes in peer response")
}

func fetchPeerEvents(addr string) ([]eventstore.Event, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	url := fmt.Sprintf("http://%s/api/events?self_only=1", net.JoinHostPort(host, "8080"))

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var events []eventstore.Event
	if err := json.NewDecoder(resp.Body).Decode(&events); err != nil {
		return nil, err
	}
	return events, nil
}

type clusterPeer struct {
	id      string
	address string
}

func (h *Handler) clusterPeers() []clusterPeer {
	byID := make(map[string]string, len(h.peerAddrs))
	for _, address := range h.peerAddrs {
		id := peerNodeID(address)
		if id != "" && id != h.selfID {
			byID[id] = address
		}
	}
	for _, node := range h.membership.AllNodes() {
		if node.ID == h.selfID {
			continue
		}
		if node.Left || node.Status == failuredetector.StatusDead {
			delete(byID, node.ID)
			continue
		}
		if validNodeAddress(node.Address) {
			byID[node.ID] = node.Address
		}
	}

	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	peers := make([]clusterPeer, 0, len(ids))
	for _, id := range ids {
		peers = append(peers, clusterPeer{id: id, address: byID[id]})
	}
	return peers
}

func (h *Handler) resolveOwnerAddress(ownerID string) (string, bool) {
	if n, ok := h.membership.GetNode(ownerID); ok {
		if n.Address != "" && !strings.HasPrefix(n.Address, "0.0.0.0:") {
			return n.Address, true
		}
	}
	for _, p := range h.peerAddrs {
		if strings.Contains(p, ownerID) {
			return p, true
		}
	}
	return "", false
}

func (h *Handler) forwardSubmit(ctx context.Context, target string, req *taskpb.Task) (*taskpb.TaskReceipt, error) {
	fwdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(
		fwdCtx,
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "forward dial %s failed: %v", target, err)
	}
	defer conn.Close()

	client := taskpb.NewTaskServiceClient(conn)
	return client.SubmitTask(fwdCtx, req)
}

func peerNodeID(addr string) string {
	host := strings.TrimSpace(addr)
	if host == "" {
		return ""
	}
	if i := strings.Index(host, ":"); i >= 0 {
		host = host[:i]
	}
	return strings.TrimPrefix(host, "d2os-")
}

func (h *Handler) statusForPeer(nodeID, current string, fetchFailed bool) string {
	if nodeID == h.selfID {
		return failuredetector.StatusAlive.String()
	}
	if node, ok := h.membership.GetNode(nodeID); ok {
		if node.Left {
			return "left"
		}
		if node.Status == failuredetector.StatusDead {
			return failuredetector.StatusDead.String()
		}
	}
	if !fetchFailed {
		return failuredetector.StatusAlive.String()
	}
	switch h.detector.Status(nodeID) {
	case failuredetector.StatusDead:
		return failuredetector.StatusDead.String()
	case failuredetector.StatusSuspected:
		return failuredetector.StatusSuspected.String()
	}
	// If the peer is unreachable in this aggregation pass, represent it as suspected
	// until detector promotes it to dead.
	if fetchFailed && current != failuredetector.StatusDead.String() {
		return failuredetector.StatusSuspected.String()
	}
	if current == "" {
		return failuredetector.StatusAlive.String()
	}
	return current
}

func (h *Handler) handleCluster(w http.ResponseWriter, r *http.Request) {
	// Internal fast path used by aggregator fan-out.
	if r.URL.Query().Get("self_only") == "1" {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		_ = json.NewEncoder(w).Encode(ClusterView{
			SelfID: h.selfID,
			Nodes:  []NodeView{h.buildLocalView()},
		})
		return
	}

	// Always include self.
	nodeMap := map[string]NodeView{
		h.selfID: h.buildLocalView(),
	}
	// Seed with local membership so committed dead nodes are not hidden.
	for _, n := range h.membership.AllNodes() {
		if n.ID == h.selfID {
			continue
		}
		nodeMap[n.ID] = NodeView{
			NodeID:       n.ID,
			DisplayName:  n.DisplayName,
			Address:      h.addressForNode(n.ID, n.Address),
			Status:       nodeStatusString(n),
			PhiValue:     h.detector.Phi(n.ID),
			TaskCount:    0,
			RingPosition: ringPosition(n.ID),
			IsSelf:       false,
		}
	}

	type result struct {
		peerID string
		addr   string
		view   *NodeView
		err    error
	}
	peers := h.clusterPeers()
	ch := make(chan result, len(peers))
	for _, peer := range peers {
		go func(p clusterPeer) {
			view, err := fetchPeerView(p.address)
			ch <- result{peerID: p.id, addr: p.address, view: view, err: err}
		}(peer)
	}

	failedFetch := make(map[string]bool, len(peers))
	deadline := time.After(2 * time.Second)
	for i := 0; i < len(peers); i++ {
		select {
		case res := <-ch:
			if res.err == nil && res.view != nil {
				v := *res.view
				if v.NodeID != h.selfID {
					v.PhiValue = h.detector.Phi(v.NodeID)
					v.Status = h.statusForPeer(v.NodeID, v.Status, false)
					if v.DisplayName == "" {
						if known, ok := h.membership.GetNode(v.NodeID); ok {
							v.DisplayName = known.DisplayName
						}
					}
				}
				v.Address = h.addressForNode(v.NodeID, v.Address)
				if !validNodeAddress(v.Address) {
					v.Address = res.addr
				}
				v.IsSelf = false
				if v.NodeID != "" {
					nodeMap[v.NodeID] = v
				}
			} else if res.peerID != "" {
				failedFetch[res.peerID] = true
				if cur, ok := nodeMap[res.peerID]; ok {
					if cur.Address == "" {
						cur.Address = res.addr
					}
					cur.PhiValue = h.detector.Phi(res.peerID)
					cur.Status = h.statusForPeer(res.peerID, cur.Status, true)
					nodeMap[res.peerID] = cur
				} else {
					nodeMap[res.peerID] = NodeView{
						NodeID:       res.peerID,
						Address:      res.addr,
						Status:       h.statusForPeer(res.peerID, "", true),
						PhiValue:     h.detector.Phi(res.peerID),
						TaskCount:    0,
						RingPosition: ringPosition(res.peerID),
						IsSelf:       false,
					}
				}
			}
		case <-deadline:
			goto done
		}
	}

done:
	// Ensure all known peers are represented even if all fetches fail.
	for _, peer := range peers {
		id, addr := peer.id, peer.address
		if cur, ok := nodeMap[id]; ok {
			if cur.Address == "" {
				cur.Address = addr
			}
			cur.PhiValue = h.detector.Phi(id)
			cur.Status = h.statusForPeer(id, cur.Status, failedFetch[id])
			nodeMap[id] = cur
			continue
		}
		nodeMap[id] = NodeView{
			NodeID:       id,
			Address:      addr,
			Status:       h.statusForPeer(id, "", true),
			PhiValue:     h.detector.Phi(id),
			TaskCount:    0,
			RingPosition: ringPosition(id),
			IsSelf:       false,
		}
	}

	for id, v := range nodeMap {
		v.IsSelf = (id == h.selfID)
		nodeMap[id] = v
	}

	views := make([]NodeView, 0, len(nodeMap))
	for _, v := range nodeMap {
		views = append(views, v)
	}
	sort.Slice(views, func(i, j int) bool { return views[i].NodeID < views[j].NodeID })

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	_ = json.NewEncoder(w).Encode(ClusterView{
		SelfID: h.selfID,
		Nodes:  views,
	})
}

func (h *Handler) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("self_only") == "1" {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		_ = json.NewEncoder(w).Encode(h.events.All())
		return
	}

	events := append([]eventstore.Event(nil), h.events.All()...)
	peers := h.clusterPeers()
	if len(peers) > 0 {
		type result struct {
			events []eventstore.Event
			err    error
		}
		ch := make(chan result, len(peers))
		for _, peer := range peers {
			go func(a string) {
				peers, err := fetchPeerEvents(a)
				ch <- result{events: peers, err: err}
			}(peer.address)
		}

		deadline := time.After(2 * time.Second)
		for i := 0; i < len(peers); i++ {
			select {
			case res := <-ch:
				if res.err == nil && len(res.events) > 0 {
					events = append(events, res.events...)
				}
			case <-deadline:
				goto done
			}
		}
	}

done:
	unique := make(map[string]eventstore.Event, len(events))
	for _, e := range events {
		key := e.Type + "|" + e.NodeID + "|" + e.Details
		if cur, ok := unique[key]; !ok || e.Timestamp.After(cur.Timestamp) {
			unique[key] = e
		}
	}

	merged := make([]eventstore.Event, 0, len(unique))
	for _, e := range unique {
		merged = append(merged, e)
	}
	if len(merged) > 1 {
		sort.Slice(merged, func(i, j int) bool {
			return merged[i].Timestamp.After(merged[j].Timestamp)
		})
	}
	if len(merged) > 120 {
		merged = merged[:120]
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	_ = json.NewEncoder(w).Encode(merged)
}

func (h *Handler) handleTasks(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method == http.MethodGet {
		h.handleTaskOwnership(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req TaskSubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	if req.TaskID == "" {
		http.Error(w, "task_id required", http.StatusBadRequest)
		return
	}

	lease, err := h.taskMgr.Submit(req.TaskID, []byte(req.Payload))
	if err != nil {
		if ownerID, ok := taskmanager.ExtractOwner(err); ok {
			if lease, payload, found := h.taskMgr.TaskRecord(req.TaskID); found {
				h.broadcastTaskReplica(TaskReplicaRequest{
					TaskID:               req.TaskID,
					Payload:              payload,
					OwnerNodeID:          ownerID,
					LeaseExpiresUnixNano: lease.ExpiresAt.UnixNano(),
					Nonce:                lease.Nonce,
				})
			}
			target, found := h.resolveOwnerAddress(ownerID)
			if !found {
				http.Error(w, fmt.Sprintf("submit failed: owner %s address unknown", ownerID), http.StatusFailedDependency)
				return
			}
			receipt, fwdErr := h.forwardSubmit(r.Context(), target, &taskpb.Task{
				TaskId: req.TaskID,
				Payload: []byte(req.Payload),
			})
			if fwdErr != nil {
				http.Error(w, fmt.Sprintf("submit failed: %s", fwdErr.Error()), http.StatusBadGateway)
				return
			}
			h.broadcastTaskReplica(TaskReplicaRequest{
				TaskID:               req.TaskID,
				Payload:              []byte(req.Payload),
				OwnerNodeID:          receipt.OwnerNodeId,
				LeaseExpiresUnixNano: receipt.LeaseExpiresUnixMs * int64(time.Millisecond),
				Nonce:                receipt.Nonce,
			})

			h.events.Add("TASK_SUBMIT", h.selfID, fmt.Sprintf("task %s assigned to %s", req.TaskID, receipt.OwnerNodeId))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(TaskSubmitResponse{
				TaskID:      receipt.TaskId,
				OwnerNodeID: receipt.OwnerNodeId,
				LeaseExpiry: receipt.LeaseExpiresUnixMs,
				Nonce:       receipt.Nonce,
			})
			return
		}
		http.Error(w, fmt.Sprintf("submit failed: %s", err.Error()), http.StatusInternalServerError)
		return
	}
	h.broadcastTaskReplica(TaskReplicaRequest{
		TaskID:               lease.TaskID,
		Payload:              []byte(req.Payload),
		OwnerNodeID:          lease.OwnerNodeID,
		LeaseExpiresUnixNano: lease.ExpiresAt.UnixNano(),
		Nonce:                lease.Nonce,
	})

	h.events.Add("TASK_SUBMIT", h.selfID, fmt.Sprintf("task %s assigned to %s", req.TaskID, lease.OwnerNodeID))

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(TaskSubmitResponse{
		TaskID:      lease.TaskID,
		OwnerNodeID: lease.OwnerNodeID,
		LeaseExpiry: lease.ExpiresAt.UnixMilli(),
		Nonce:       lease.Nonce,
	})
}

func (h *Handler) handleTaskOwnership(w http.ResponseWriter, r *http.Request) {
	view := TaskOwnershipView{SelfID: h.selfID}
	for _, taskID := range h.taskMgr.OwnedTasks() {
		view.Tasks = append(view.Tasks, OwnedTask{TaskID: taskID, OwnerNodeID: h.selfID})
	}
	sort.Slice(view.Tasks, func(i, j int) bool { return view.Tasks[i].TaskID < view.Tasks[j].TaskID })
	if r.URL.Query().Get("self_only") == "1" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(view)
		return
	}

	peers := h.clusterPeers()
	ch := make(chan TaskOwnershipView, len(peers))
	for _, peer := range peers {
		go func(p clusterPeer) {
			peerView, err := fetchPeerTaskOwnership(p.address)
			if err == nil {
				ch <- peerView
				return
			}
			ch <- TaskOwnershipView{}
		}(peer)
	}

	owners := make(map[string]string, len(view.Tasks))
	for _, task := range view.Tasks {
		owners[task.TaskID] = task.OwnerNodeID
	}
	deadline := time.After(2 * time.Second)
	for i := 0; i < len(peers); i++ {
		select {
		case peerView := <-ch:
			for _, task := range peerView.Tasks {
				owners[task.TaskID] = task.OwnerNodeID
			}
		case <-deadline:
			i = len(peers)
		}
	}

	view.Tasks = view.Tasks[:0]
	for taskID, ownerID := range owners {
		view.Tasks = append(view.Tasks, OwnedTask{TaskID: taskID, OwnerNodeID: ownerID})
	}
	sort.Slice(view.Tasks, func(i, j int) bool { return view.Tasks[i].TaskID < view.Tasks[j].TaskID })
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(view)
}

func (h *Handler) handleTaskReplica(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req TaskReplicaRequest
	decoder := json.NewDecoder(io.LimitReader(r.Body, 8<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil || req.TaskID == "" || req.OwnerNodeID == "" {
		http.Error(w, "invalid task replica", http.StatusBadRequest)
		return
	}
	h.taskMgr.StoreReplica(req.TaskID, req.Payload, req.OwnerNodeID, req.LeaseExpiresUnixNano, req.Nonce)
	w.WriteHeader(http.StatusNoContent)
}

func fetchPeerTaskOwnership(address string) (TaskOwnershipView, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return TaskOwnershipView{}, err
	}
	url := fmt.Sprintf("http://%s/api/tasks?self_only=1", net.JoinHostPort(host, "8080"))
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return TaskOwnershipView{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return TaskOwnershipView{}, fmt.Errorf("peer returned %s", resp.Status)
	}
	var view TaskOwnershipView
	if err := json.NewDecoder(resp.Body).Decode(&view); err != nil {
		return TaskOwnershipView{}, err
	}
	return view, nil
}

func (h *Handler) broadcastTaskReplica(replica TaskReplicaRequest) {
	body, err := json.Marshal(replica)
	if err != nil {
		return
	}
	client := &http.Client{Timeout: 900 * time.Millisecond}
	var wg sync.WaitGroup
	for _, peer := range h.clusterPeers() {
		if peer.id == replica.OwnerNodeID {
			continue
		}
		if node, ok := h.membership.GetNode(peer.id); ok && node.Status != failuredetector.StatusAlive {
			continue
		}
		wg.Add(1)
		go func(p clusterPeer) {
			defer wg.Done()
			host, _, err := net.SplitHostPort(p.address)
			if err != nil {
				return
			}
			url := fmt.Sprintf("http://%s/api/tasks/replica", net.JoinHostPort(host, "8080"))
			ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
			if err != nil {
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
		}(peer)
	}
	wg.Wait()
}

// ringPosition uses binary to avoid import issues - kept for reference.
var _ = binary.LittleEndian
