package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/d2os/d2os/config"
	"github.com/d2os/d2os/dashboard"
	gossippb "github.com/d2os/d2os/gen/gossip"
	membershippb "github.com/d2os/d2os/gen/membership"
	taskpb "github.com/d2os/d2os/gen/task"
	"github.com/d2os/d2os/internal/apihandler"
	"github.com/d2os/d2os/internal/eventstore"
	"github.com/d2os/d2os/internal/failuredetector"
	"github.com/d2os/d2os/internal/gossip"
	"github.com/d2os/d2os/internal/grpchandlers"
	"github.com/d2os/d2os/internal/membership"
	"github.com/d2os/d2os/internal/metrics"
	"github.com/d2os/d2os/internal/raft"
	"github.com/d2os/d2os/internal/taskmanager"
	"github.com/d2os/d2os/pkg/hash"
	eraft "go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		os.Exit(1)
	}

	logger, err := zap.NewProduction()
	if err != nil {
		_, _ = os.Stderr.WriteString("failed to initialize logger: " + err.Error() + "\n")
		os.Exit(1)
	}
	defer func() { _ = logger.Sync() }()
	fmt.Println("CHECKPOINT 1: logger ok")

	registry := metrics.NewRegistry()
	events := eventstore.New(500)
	fmt.Println("CHECKPOINT 2: registry ok")
	detector := failuredetector.New(failuredetector.Config{
		WindowSize:    cfg.FailureDetector.WindowSize,
		BaseThreshold: cfg.FailureDetector.BaseThreshold,
		SensitivityK:  cfg.FailureDetector.SensitivityK,
	})
	fmt.Println("CHECKPOINT 3: detector ok")
	ring := hash.NewRing(cfg.HashRing.VirtualNodes)
	fmt.Println("CHECKPOINT 4: ring ok")
	ring.AddNode(cfg.Node.ID, 1.0)

	var membershipManager *membership.Manager
	var taskMgr *taskmanager.Manager // add this
	var applyMembershipEntry func(entry membership.MembershipEntry, source string)
	selfRaftID := raftNodeID(cfg.Node.ID)
	raftPeers, raftAddrByID := buildRaftCluster(cfg)
	raftWrapper, err := raft.New(selfRaftID, raftPeers, func(entry raft.MembershipEntry) {
		if applyMembershipEntry == nil {
			return
		}
		applyMembershipEntry(membership.MembershipEntry{
			NodeID:      entry.NodeID,
			DisplayName: entry.DisplayName,
			Address:     entry.Address,
			Event:       entry.Event,
			TimestampMs: entry.TimestampMs,
		}, "raft")
	})
	if err != nil {
		logger.Fatal("failed to initialize raft", zap.Error(err))
	}
	raftTransport := newRaftRPCTransport(raftAddrByID)
	raftWrapper.SetSendFunc(func(parent context.Context, msg raftpb.Message) error {
		sendCtx, cancel := context.WithTimeout(parent, 8*time.Second)
		defer cancel()
		return raftTransport.Send(sendCtx, msg)
	})
	fmt.Println("CHECKPOINT 5: raft ok")
	membershipManager = membership.NewManager(
		membership.Config{SelfID: cfg.Node.ID, SelfAddress: cfg.Node.Address},
		raftAdapter{wrapper: raftWrapper},
	)
	fmt.Println("CHECKPOINT 6: membership ok")
	membershipManager.SetDetector(detector)
	fmt.Println("CHECKPOINT 7: setdetector ok")

	gossipEngine := gossip.NewEngine(gossip.Config{Interval: cfg.Gossip.Interval, Fanout: cfg.Gossip.Fanout, DedupWindow: cfg.Gossip.DedupWindow}, cfg.Node.ID, detector)
	fmt.Println("CHECKPOINT 8: gossip ok")
	gossipEngine.SetRoundObserver(func() {
		registry.GossipRoundsCounter().WithLabelValues(cfg.Node.ID).Inc()
	})
	gossipEngine.UpdatePeers(cfg.Node.Peers)
	refreshGossipPeers := func() {
		peerSet := make(map[string]struct{})
		for _, peer := range cfg.Node.Peers {
			peerID := nodeIDFromPeerAddress(peer)
			if node, ok := membershipManager.GetNode(peerID); ok && node.Left {
				continue
			}
			peerSet[peer] = struct{}{}
		}
		peers := make([]string, 0, len(peerSet))
		for peer := range peerSet {
			peers = append(peers, peer)
		}
		sort.Strings(peers)
		gossipEngine.UpdatePeers(peers)
	}
	gossipEngine.SetMessageBuilder(func() *gossippb.GossipMessage {
		nodes := membershipManager.AllNodes()
		states := make([]*gossippb.NodeState, 0, len(nodes))
		for _, n := range nodes {
			states = append(states, &gossippb.NodeState{
				NodeId:         n.ID,
				Address:        n.Address,
				Status:         detectorStatusToProto(n.Status),
				Version:        n.Version,
				LastSeenUnixMs: time.Now().UnixMilli(),
			})
		}
		return &gossippb.GossipMessage{
			NodeId:      cfg.Node.ID,
			States:      states,
			VectorClock: gossipEngine.VectorClockSnapshot(),
		}
	})
	taskMgr = taskmanager.NewManager(taskmanager.Config{
		SelfID:             cfg.Node.ID,
		TTL:                cfg.Lease.TTL,
		ClockSkewTolerance: cfg.Lease.ClockSkewTolerance,
		LoadThreshold:      cfg.HashRing.LoadThreshold,
	}, ring, &membershipAdapter{manager: membershipManager})
	var rebalanceMu sync.Mutex
	rebalanceTasks := func(rejoinedNodeID string) {
		rebalanceMu.Lock()
		defer rebalanceMu.Unlock()
		if taskMgr == nil {
			return
		}
		activeNodes := membershipManager.GetAliveNodes()
		coordinators := make([]membership.NodeInfo, 0, len(activeNodes))
		for _, node := range activeNodes {
			if node.ID != rejoinedNodeID {
				coordinators = append(coordinators, node)
			}
		}
		if len(coordinators) == 0 {
			return
		}
		sort.Slice(coordinators, func(i, j int) bool { return coordinators[i].ID < coordinators[j].ID })
		// Replicas on every node can observe the same ring change. Pick one
		// pre-existing active node as coordinator so a rejoining node can recover
		// its workload from a healthy replica.
		if coordinators[0].ID != cfg.Node.ID {
			return
		}
		moved := 0
		for _, plan := range taskMgr.PlanRebalance(rejoinedNodeID) {
			var lease taskmanager.Lease
			var ok bool
			if plan.OwnerNodeID == cfg.Node.ID {
				lease, ok = taskMgr.SetTaskOwner(plan.TaskID, cfg.Node.ID, 0, 0)
			} else {
				address, found := resolveTaskNodeAddress(plan.OwnerNodeID, membershipManager, cfg.Node.Peers)
				if !found {
					logger.Warn("task rebalancing target address unknown",
						zap.String("task_id", plan.TaskID),
						zap.String("owner_id", plan.OwnerNodeID),
					)
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				receipt, err := submitTaskToNode(ctx, address, plan.TaskID, plan.Payload)
				cancel()
				if err != nil {
					logger.Warn("task rebalancing transfer failed",
						zap.String("task_id", plan.TaskID),
						zap.String("owner_id", plan.OwnerNodeID),
						zap.Error(err),
					)
					continue
				}
				lease, ok = taskMgr.SetTaskOwner(
					plan.TaskID,
					receipt.OwnerNodeId,
					receipt.LeaseExpiresUnixMs*int64(time.Millisecond),
					receipt.Nonce,
				)
			}
			if !ok || (lease.OwnerNodeID == plan.PreviousOwner && !plan.RestoreOwner) {
				continue
			}
			moved++
			details := fmt.Sprintf("task %s reassigned to %s", plan.TaskID, lease.OwnerNodeID)
			if plan.RestoreOwner {
				details = fmt.Sprintf("task %s restored on rejoined node %s", plan.TaskID, lease.OwnerNodeID)
			}
			events.Add("TASK_REASSIGN", plan.PreviousOwner, details)
			replicateTaskToPeers(membershipManager, cfg.Node.ID, cfg.Node.Peers, apihandler.TaskReplicaRequest{
				TaskID:               plan.TaskID,
				Payload:              plan.Payload,
				OwnerNodeID:          lease.OwnerNodeID,
				LeaseExpiresUnixNano: lease.ExpiresAt.UnixNano(),
				Nonce:                lease.Nonce,
			})
		}
		if moved > 0 {
			registry.ReassignmentsCounter().WithLabelValues(cfg.Node.ID).Add(float64(moved))
			registry.TaskCountGauge().WithLabelValues(cfg.Node.ID).Set(float64(taskMgr.TaskCount()))
			events.Add("TASK_REASSIGN_SUMMARY", cfg.Node.ID, fmt.Sprintf("rebalanced %d workloads across the active ring", moved))
		}
	}

	applyMembershipEntry = func(entry membership.MembershipEntry, source string) {
		if membershipManager == nil {
			return
		}
		membershipManager.ApplyCommit(entry)
		refreshGossipPeers()
		logger.Info("membership entry applied",
			zap.String("source", source),
			zap.String("local_node_id", cfg.Node.ID),
			zap.String("entry_node_id", entry.NodeID),
			zap.String("event", entry.Event),
			zap.Int64("entry_ts", entry.TimestampMs),
		)

		switch entry.Event {
		case "JOIN":
			ring.AddNode(entry.NodeID, 1.0)
			registry.NodeStatusGauge().WithLabelValues(cfg.Node.ID, entry.NodeID).Set(statusMetricValue(failuredetector.StatusAlive))
			events.Add("NODE_JOIN", entry.NodeID, fmt.Sprintf("node joined at %s", entry.Address))
			go rebalanceTasks(entry.NodeID)
		case "LEAVE":
			ring.RemoveNode(entry.NodeID)
			registry.NodeStatusGauge().WithLabelValues(cfg.Node.ID, entry.NodeID).Set(statusMetricValue(failuredetector.StatusSuspected))
			events.Add("NODE_LEAVE", entry.NodeID, "node left cluster")
			go rebalanceTasks("")
		case "DEAD":
			ring.RemoveNode(entry.NodeID)
			registry.NodeStatusGauge().WithLabelValues(cfg.Node.ID, entry.NodeID).Set(statusMetricValue(failuredetector.StatusDead))
			events.Add("NODE_DEAD", entry.NodeID, "node marked dead")
			go rebalanceTasks("")
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go raftWrapper.Run(ctx, time.Duration(cfg.Raft.HeartbeatTick)*100*time.Millisecond)
	// Re-announce self in case it was previously marked DEAD.
	go func() {
		const maxAttempts = 6
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			if err := membershipManager.ForceJoin(cfg.Node.ID, cfg.Node.Address); err == nil {
				logger.Info("self JOIN proposed", zap.Int("attempt", attempt))
				return
			}
			logger.Warn("self JOIN propose failed", zap.Int("attempt", attempt))
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(unaryLoggingMetricsInterceptor(logger, registry, cfg.Node.ID)),
		grpc.StreamInterceptor(streamLoggingMetricsInterceptor(logger, registry, cfg.Node.ID)),
		// TODO(v2): TLS configuration - see TR-18
	)
	gossipHandler := grpchandlers.NewGossipHandler(
		gossipEngine, membershipManager, detector, cfg.Node.ID, logger,
	)
	gossipHandler.SetMembershipApplyCallback(func(entry membership.MembershipEntry, source string) {
		if applyMembershipEntry != nil {
			applyMembershipEntry(entry, source)
		}
	})
	taskHandler := grpchandlers.NewTaskHandler(
		taskMgr, membershipManager, detector, cfg.Node.ID, logger, cfg.Node.Peers,
	)
	taskHandler.SetTaskReplicator(func(taskID string, payload []byte, ownerID string, expiresAtUnixNano int64, nonce uint64) {
		replicateTaskToPeers(membershipManager, cfg.Node.ID, cfg.Node.Peers, apihandler.TaskReplicaRequest{
			TaskID:               taskID,
			Payload:              payload,
			OwnerNodeID:          ownerID,
			LeaseExpiresUnixNano: expiresAtUnixNano,
			Nonce:                nonce,
		})
	})
	membershipHandler := grpchandlers.NewMembershipHandler(
		membershipManager, raftWrapper, cfg.Node.ID, logger,
	)

	gossippb.RegisterGossipServiceServer(grpcServer, gossipHandler)
	taskpb.RegisterTaskServiceServer(grpcServer, taskHandler)
	membershippb.RegisterMembershipServiceServer(grpcServer, membershipHandler)
	// Enable gRPC reflection for grpcurl and debugging tools
	reflection.Register(grpcServer)

	wg := &sync.WaitGroup{}
	wg.Add(2)
	go serveHTTP(ctx, wg, registry.Handler(), cfg.Ports.Metrics, logger)
	events.Add("NODE_START", cfg.Node.ID, "node started")

	// API handler with dashboard file server
	apiHandler := apihandler.New(membershipManager, detector, taskMgr, events, cfg.Node.ID, dashboard.Files, cfg.Node.Peers)
	dashMux := http.NewServeMux()
	apiHandler.Register(dashMux)
	go serveHTTP(ctx, wg, dashMux, cfg.Ports.Dashboard, logger)

	go gossipEngine.Start(ctx)
	go gossipEngine.StartAntiEntropy(ctx, cfg.Gossip.AntiEntropyInterval)
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				nodes := membershipManager.AllNodes()
				registry.PhiGauge().Reset()
				registry.NodeStatusGauge().Reset()
				for _, n := range nodes {
					statusValue := n.Status
					if n.ID != cfg.Node.ID && n.Status != failuredetector.StatusDead {
						switch detector.Status(n.ID) {
						case failuredetector.StatusDead:
							statusValue = failuredetector.StatusDead
						case failuredetector.StatusSuspected:
							statusValue = failuredetector.StatusSuspected
						}
					}
					registry.NodeStatusGauge().WithLabelValues(cfg.Node.ID, n.ID).Set(statusMetricValue(statusValue))

					phi := 0.0
					if n.ID != cfg.Node.ID {
						phi = detector.Phi(n.ID)
					}
					registry.PhiGauge().WithLabelValues(cfg.Node.ID, n.ID).Set(phi)
				}
				registry.TaskCountGauge().WithLabelValues(cfg.Node.ID).Set(float64(taskMgr.TaskCount()))
			}
		}
	}()

	// Failure detector status monitoring: promote sustained suspicions to DEAD
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		suspectedSince := map[string]time.Time{}
		promoted := map[string]bool{}
		lastStatus := map[string]failuredetector.NodeStatus{}
		deadProposedAt := map[string]time.Time{}
		deadFallbackApplied := map[string]bool{}

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				nodes := membershipManager.AllNodes()
				for _, n := range nodes {
					if n.ID == cfg.Node.ID || n.Status == failuredetector.StatusDead {
						lastStatus[n.ID] = failuredetector.StatusDead
						delete(suspectedSince, n.ID)
						delete(promoted, n.ID)
						delete(deadProposedAt, n.ID)
						delete(deadFallbackApplied, n.ID)
						continue
					}
					st := detector.Status(n.ID)
					if prev, ok := lastStatus[n.ID]; !ok {
						lastStatus[n.ID] = st
					} else if prev != st {
						lastStatus[n.ID] = st
						if st == failuredetector.StatusSuspected {
							events.Add("NODE_SUSPECTED", n.ID, fmt.Sprintf("phi %.2f exceeded threshold %.2f", detector.Phi(n.ID), detector.AdaptiveThreshold(n.ID)))
						}
						if st == failuredetector.StatusAlive {
							events.Add("NODE_RECOVERED", n.ID, "node heartbeat resumed")
						}
					}

					if st == failuredetector.StatusSuspected {
						if _, ok := suspectedSince[n.ID]; !ok {
							suspectedSince[n.ID] = time.Now()
						}
						// Sustained suspicion window before proposing DEAD.
						if time.Since(suspectedSince[n.ID]) >= 3*time.Second {
							if last, ok := deadProposedAt[n.ID]; ok && time.Since(last) < 3*time.Second {
								continue
							}
							deadProposedAt[n.ID] = time.Now()
							if err := membershipManager.MarkDead(n.ID); err == nil {
								logger.Warn("proposed DEAD for suspected node",
									zap.String("node_id", n.ID),
									zap.Float64("phi", detector.Phi(n.ID)),
								)
							}
						}
						// Fallback if raft commit is not completing for too long.
						if time.Since(suspectedSince[n.ID]) >= 12*time.Second && !deadFallbackApplied[n.ID] {
							deadFallbackApplied[n.ID] = true
							if applyMembershipEntry != nil {
								applyMembershipEntry(membership.MembershipEntry{
									NodeID:      n.ID,
									Address:     n.Address,
									Event:       "DEAD",
									TimestampMs: time.Now().UnixMilli(),
								}, "local-fallback")
							}
						}
						continue
					}

					// Alive again: clear suspicion.
					delete(suspectedSince, n.ID)
					delete(promoted, n.ID)
					delete(deadProposedAt, n.ID)
					delete(deadFallbackApplied, n.ID)
				}
			}
		}
	}()

	lis, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.Ports.GRPC))
	if err != nil {
		logger.Fatal("failed to open gRPC listener", zap.Error(err))
	}
	go func() {
		if serveErr := grpcServer.Serve(lis); serveErr != nil {
			logger.Error("gRPC server stopped", zap.Error(serveErr))
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	cancel()
	grpcServer.GracefulStop()
	raftWrapper.Stop()
	raftTransport.Close()
	_ = lis.Close()
	gossipEngine.Stop()
	ctxWait, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	<-ctxWait.Done()
	wg.Wait()
}

type membershipAdapter struct {
	manager *membership.Manager
}

type raftAdapter struct {
	wrapper *raft.RaftWrapper
}

func (a raftAdapter) Propose(entry membership.MembershipEntry) error {
	return a.wrapper.Propose(raft.MembershipEntry{
		NodeID:      entry.NodeID,
		DisplayName: entry.DisplayName,
		Address:     entry.Address,
		Event:       entry.Event,
		TimestampMs: entry.TimestampMs,
	})
}

func raftNodeID(nodeID string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(nodeID))
	v := h.Sum64()
	if v == 0 {
		return 1
	}
	return v
}

func (m *membershipAdapter) GetAliveNodes() []taskmanager.NodeInfo {
	nodes := m.manager.GetAliveNodes()
	out := make([]taskmanager.NodeInfo, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, taskmanager.NodeInfo{ID: n.ID, Address: n.Address, Status: int(n.Status), Version: n.Version})
	}
	return out
}

func (m *membershipAdapter) GetNode(id string) (taskmanager.NodeInfo, bool) {
	n, ok := m.manager.GetNode(id)
	if !ok {
		return taskmanager.NodeInfo{}, false
	}
	return taskmanager.NodeInfo{ID: n.ID, Address: n.Address, Status: int(n.Status), Version: n.Version}, true
}

func serveHTTP(ctx context.Context, wg *sync.WaitGroup, handler http.Handler, port int, logger *zap.Logger) {
	defer wg.Done()
	srv := &http.Server{Addr: fmt.Sprintf(":%d", port), Handler: handler}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("http server stopped", zap.Error(err))
	}
}

func unaryLoggingMetricsInterceptor(logger *zap.Logger, registry *metrics.Registry, nodeID string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logger.Info("grpc unary", zap.String("method", info.FullMethod), zap.Duration("duration", time.Since(start)), zap.Error(err))
		return resp, err
	}
}

func streamLoggingMetricsInterceptor(logger *zap.Logger, registry *metrics.Registry, nodeID string) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		logger.Info("grpc stream", zap.String("method", info.FullMethod), zap.Duration("duration", time.Since(start)), zap.Error(err))
		return err
	}
}

func detectorStatusToProto(s failuredetector.NodeStatus) gossippb.NodeStatus {
	switch s {
	case failuredetector.StatusSuspected:
		return gossippb.NodeStatus_SUSPECTED
	case failuredetector.StatusDead:
		return gossippb.NodeStatus_DEAD
	default:
		return gossippb.NodeStatus_ALIVE
	}
}

func statusMetricValue(s failuredetector.NodeStatus) float64 {
	switch s {
	case failuredetector.StatusSuspected:
		return 1
	case failuredetector.StatusDead:
		return 2
	default:
		return 0
	}
}

func buildRaftCluster(cfg *config.Config) ([]eraft.Peer, map[uint64]string) {
	nodeAddr := map[string]string{
		cfg.Node.ID: cfg.Node.Address,
	}
	for _, peer := range cfg.Node.Peers {
		if id := nodeIDFromPeerAddress(peer); id != "" {
			nodeAddr[id] = peer
		}
	}

	nodeIDs := make([]string, 0, len(nodeAddr))
	for id := range nodeAddr {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)

	peers := make([]eraft.Peer, 0, len(nodeIDs))
	addrByRaftID := make(map[uint64]string, len(nodeIDs))
	for _, id := range nodeIDs {
		rid := raftNodeID(id)
		peers = append(peers, eraft.Peer{ID: rid})
		addrByRaftID[rid] = nodeAddr[id]
	}
	return peers, addrByRaftID
}

func nodeIDFromPeerAddress(addr string) string {
	host := strings.TrimSpace(addr)
	if host == "" {
		return ""
	}
	if i := strings.Index(host, ":"); i >= 0 {
		host = host[:i]
	}
	host = strings.TrimPrefix(host, "d2os-")
	return host
}

func resolveTaskNodeAddress(nodeID string, manager *membership.Manager, configuredPeers []string) (string, bool) {
	if node, ok := manager.GetNode(nodeID); ok && isRoutableGrpcAddress(node.Address) {
		return node.Address, true
	}
	for _, address := range configuredPeers {
		if nodeIDFromPeerAddress(address) == nodeID {
			return address, true
		}
	}
	return "", false
}

func isRoutableGrpcAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil || host == "" || strings.EqualFold(host, "localhost") {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return !ip.IsUnspecified() && !ip.IsLoopback()
	}
	return true
}

func submitTaskToNode(ctx context.Context, address, taskID string, payload []byte) (*taskpb.TaskReceipt, error) {
	conn, err := grpc.DialContext(ctx, address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return taskpb.NewTaskServiceClient(conn).SubmitTask(ctx, &taskpb.Task{
		TaskId:  taskID,
		Payload: payload,
	})
}

func replicateTaskToPeers(manager *membership.Manager, selfID string, configuredPeers []string, replica apihandler.TaskReplicaRequest) {
	configuredByID := make(map[string]string, len(configuredPeers))
	for _, address := range configuredPeers {
		id := nodeIDFromPeerAddress(address)
		if id != "" {
			configuredByID[id] = address
		}
	}
	addressByID := make(map[string]string)
	for _, node := range manager.GetAliveNodes() {
		if node.ID == selfID || node.ID == replica.OwnerNodeID {
			continue
		}
		if isRoutableGrpcAddress(node.Address) {
			addressByID[node.ID] = node.Address
		} else if address := configuredByID[node.ID]; address != "" {
			addressByID[node.ID] = address
		}
	}

	body, err := json.Marshal(replica)
	if err != nil {
		return
	}
	client := &http.Client{Timeout: 900 * time.Millisecond}
	var wg sync.WaitGroup
	for _, address := range addressByID {
		wg.Add(1)
		go func(peerAddress string) {
			defer wg.Done()
			host, _, err := net.SplitHostPort(peerAddress)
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
		}(address)
	}
	wg.Wait()
}

type raftRPCTransport struct {
	mu      sync.Mutex
	conns   map[string]*grpc.ClientConn
	clients map[string]membershippb.MembershipServiceClient
	addrBy  map[uint64]string
}

func newRaftRPCTransport(addrBy map[uint64]string) *raftRPCTransport {
	cp := make(map[uint64]string, len(addrBy))
	for k, v := range addrBy {
		cp[k] = v
	}
	return &raftRPCTransport{
		conns:   make(map[string]*grpc.ClientConn),
		clients: make(map[string]membershippb.MembershipServiceClient),
		addrBy:  cp,
	}
}

func (t *raftRPCTransport) Send(ctx context.Context, msg raftpb.Message) error {
	target, ok := t.addrBy[msg.To]
	if !ok || target == "" {
		return fmt.Errorf("raft transport target unknown for id=%d", msg.To)
	}
	data, err := msg.Marshal()
	if err != nil {
		return err
	}
	client, err := t.clientFor(ctx, target)
	if err != nil {
		return err
	}
	_, err = client.SendRaft(ctx, &membershippb.RaftEnvelope{Data: data})
	if err != nil {
		t.dropClient(target)
		return err
	}
	return nil
}

func (t *raftRPCTransport) clientFor(ctx context.Context, target string) (membershippb.MembershipServiceClient, error) {
	t.mu.Lock()
	if c, ok := t.clients[target]; ok {
		t.mu.Unlock()
		return c, nil
	}
	t.mu.Unlock()

	conn, err := grpc.DialContext(
		ctx,
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, err
	}
	client := membershippb.NewMembershipServiceClient(conn)

	t.mu.Lock()
	if existing, ok := t.clients[target]; ok {
		t.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	t.clients[target] = client
	t.conns[target] = conn
	t.mu.Unlock()
	return client, nil
}

func (t *raftRPCTransport) dropClient(target string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if conn, ok := t.conns[target]; ok {
		_ = conn.Close()
	}
	delete(t.conns, target)
	delete(t.clients, target)
}

func (t *raftRPCTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for target, conn := range t.conns {
		_ = conn.Close()
		delete(t.conns, target)
		delete(t.clients, target)
	}
}
