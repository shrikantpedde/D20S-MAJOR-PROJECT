package apihandler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	taskpb "github.com/d2os/d2os/gen/task"
	"github.com/d2os/d2os/internal/membership"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	minClusterNodes = 3
	maxClusterNodes = 10
	nodeMutationTTL = 30 * time.Second
)

var (
	nodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	dnsHostPattern = regexp.MustCompile(`(?i)^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)*$`)
)

type pendingNodeMutation struct {
	event     string
	expiresAt time.Time
}

type NodeMutationRequest struct {
	DisplayName string `json:"display_name,omitempty"`
	NodeID      string `json:"node_id,omitempty"`
	Address     string `json:"address,omitempty"`
	Force       bool   `json:"force,omitempty"`
}

type NodeMutationResponse struct {
	NodeID      string `json:"node_id"`
	DisplayName string `json:"display_name,omitempty"`
	Address     string `json:"address,omitempty"`
	Status      string `json:"status"`
	ActiveNodes int    `json:"active_nodes"`
	MinNodes    int    `json:"min_nodes"`
	MaxNodes    int    `json:"max_nodes"`
}

func (h *Handler) handleNodes(w http.ResponseWriter, r *http.Request) {
	setNodeAPIHeaders(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req NodeMutationRequest
	decoder := json.NewDecoder(io.LimitReader(r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	req.DisplayName = strings.TrimSpace(req.DisplayName)
	req.NodeID = strings.TrimSpace(req.NodeID)
	req.Address = strings.TrimSpace(req.Address)
	if req.DisplayName != "" && !validDisplayName(req.DisplayName) {
		http.Error(w, "name must be 1-64 characters and cannot contain control characters", http.StatusBadRequest)
		return
	}
	if req.NodeID == "" && req.DisplayName == "" {
		http.Error(w, "name is required", http.StatusBadRequest)
		return
	}
	if req.NodeID != "" {
		if !nodeIDPattern.MatchString(req.NodeID) {
			http.Error(w, "invalid internal node ID", http.StatusBadRequest)
			return
		}
		if req.Address == "" {
			if node, ok := h.membership.GetNode(req.NodeID); ok {
				req.Address = h.addressForNode(req.NodeID, node.Address)
			}
		}
		if !validNodeAddress(req.Address) {
			http.Error(w, "could not resolve this node's internal worker address", http.StatusBadRequest)
			return
		}
	}

	h.nodeMutationMu.Lock()
	defer h.nodeMutationMu.Unlock()

	probe := h.probeNode
	if probe == nil {
		probe = probeNodeIdentity
	}
	active := h.activeNodeIDsLocked()
	probed := false
	if req.NodeID == "" {
		if len(active) >= maxClusterNodes {
			http.Error(w, fmt.Sprintf("cluster limit is %d active nodes", maxClusterNodes), http.StatusConflict)
			return
		}
		workerOrder := []int{6, 7, 8, 9, 10, 1, 2, 3, 4, 5}
		for _, slot := range workerOrder {
			candidate := fmt.Sprintf("node-%d", slot)
			if _, exists := active[candidate]; exists {
				continue
			}
			candidateAddress := fmt.Sprintf("d2os-%s:50051", candidate)
			actualID, err := probe(candidateAddress)
			if err != nil || actualID != candidate {
				continue
			}
			req.NodeID = candidate
			req.Address = candidateAddress
			probed = true
			break
		}
		if req.NodeID == "" {
			http.Error(w, "no ready worker was found. Start the worker containers with `docker compose up -d`, then try again", http.StatusBadGateway)
			return
		}
	}
	if req.DisplayName != "" {
		for _, node := range h.membership.AllNodes() {
			if node.ID != req.NodeID && strings.EqualFold(node.DisplayName, req.DisplayName) {
				http.Error(w, "that name is already assigned to another node", http.StatusConflict)
				return
			}
		}
	}
	if _, exists := active[req.NodeID]; exists {
		if node, known := h.membership.GetNode(req.NodeID); known && node.Status.String() == "alive" && !node.Left && !req.Force {
			writeNodeMutationResponse(w, http.StatusOK, NodeMutationResponse{
				NodeID:      req.NodeID,
				DisplayName: node.DisplayName,
				Address:     h.addressForNode(req.NodeID, node.Address),
				Status:      "already-active",
				ActiveNodes: len(active),
				MinNodes:    minClusterNodes,
				MaxNodes:    maxClusterNodes,
			})
			return
		}
		if !req.Force {
			http.Error(w, "node is already active or a join is pending", http.StatusConflict)
			return
		}
	}
	if !probed {
		actualID, err := probe(req.Address)
		if err != nil {
			http.Error(w, fmt.Sprintf("worker %s is not running yet; start it with `docker compose up -d d2os-%s` and retry", req.NodeID, req.NodeID), http.StatusBadGateway)
			return
		}
		if actualID != req.NodeID {
			http.Error(w, fmt.Sprintf("address belongs to node %q, not %q", actualID, req.NodeID), http.StatusConflict)
			return
		}
	}
	var joinErr error
	if req.Force {
		joinErr = h.membership.ForceJoinNamed(req.NodeID, req.Address, req.DisplayName)
	} else {
		joinErr = h.membership.AddNodeNamed(req.NodeID, req.Address, req.DisplayName)
	}
	if joinErr != nil {
		http.Error(w, "could not propose node join: "+joinErr.Error(), http.StatusServiceUnavailable)
		return
	}
	h.pendingNodeMutations[req.NodeID] = pendingNodeMutation{event: "JOIN", expiresAt: time.Now().Add(nodeMutationTTL)}

	status := "joining"
	if req.Force {
		status = "rejoining"
	}
	writeNodeMutationResponse(w, http.StatusAccepted, NodeMutationResponse{
		NodeID:      req.NodeID,
		DisplayName: req.DisplayName,
		Address:     req.Address,
		Status:      status,
		ActiveNodes: len(h.activeNodeIDsLocked()),
		MinNodes:    minClusterNodes,
		MaxNodes:    maxClusterNodes,
	})
}

func (h *Handler) handleNode(w http.ResponseWriter, r *http.Request) {
	setNodeAPIHeaders(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodDelete {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/api/nodes/")
	if path == "" || strings.Contains(path, "/") || !nodeIDPattern.MatchString(path) {
		http.Error(w, "valid node_id path segment required", http.StatusBadRequest)
		return
	}
	h.nodeMutationMu.Lock()
	defer h.nodeMutationMu.Unlock()

	active := h.activeNodeIDsLocked()
	if _, exists := active[path]; !exists {
		http.Error(w, "node is not active", http.StatusNotFound)
		return
	}
	if len(active) <= minClusterNodes {
		http.Error(w, fmt.Sprintf("at least %d active nodes must remain", minClusterNodes), http.StatusConflict)
		return
	}
	if err := h.membership.MarkLeave(path); err != nil {
		if errors.Is(err, membership.ErrMinimumNodes) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, "could not propose node removal: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	h.pendingNodeMutations[path] = pendingNodeMutation{event: "LEAVE", expiresAt: time.Now().Add(nodeMutationTTL)}

	node, _ := h.membership.GetNode(path)
	writeNodeMutationResponse(w, http.StatusAccepted, NodeMutationResponse{
		NodeID:      path,
		Address:     node.Address,
		Status:      "leaving",
		ActiveNodes: len(h.activeNodeIDsLocked()),
		MinNodes:    minClusterNodes,
		MaxNodes:    maxClusterNodes,
	})
}

func (h *Handler) activeNodeIDsLocked() map[string]struct{} {
	active := make(map[string]struct{})
	for _, node := range h.membership.GetAliveNodes() {
		active[node.ID] = struct{}{}
	}

	now := time.Now()
	for id, pending := range h.pendingNodeMutations {
		node, known := h.membership.GetNode(id)
		if pending.event == "JOIN" && known && node.Status.String() == "alive" && !node.Left {
			delete(h.pendingNodeMutations, id)
			continue
		}
		if pending.event == "LEAVE" && known && (node.Left || node.Status.String() != "alive") {
			delete(h.pendingNodeMutations, id)
			continue
		}
		if now.After(pending.expiresAt) {
			delete(h.pendingNodeMutations, id)
			continue
		}
		switch pending.event {
		case "JOIN":
			active[id] = struct{}{}
		case "LEAVE":
			delete(active, id)
		}
	}
	return active
}

func validNodeAddress(address string) bool {
	host, portText, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return false
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return !ip.IsUnspecified()
	}
	return dnsHostPattern.MatchString(host)
}

func validDisplayName(name string) bool {
	if name == "" || utf8.RuneCountInString(name) > 64 {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func probeNodeIdentity(address string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	resp, err := taskpb.NewTaskServiceClient(conn).GetClusterState(ctx, &taskpb.ClusterStateRequest{NodeId: "node-manager-probe"})
	if err != nil {
		return "", err
	}
	return resp.GetNodeId(), nil
}

func setNodeAPIHeaders(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "POST, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
}

func writeNodeMutationResponse(w http.ResponseWriter, status int, resp NodeMutationResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

func nodeStatusString(node membership.NodeInfo) string {
	if node.Left {
		return "left"
	}
	return node.Status.String()
}
