package hash

import (
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
)

// Ring is a thread-safe consistent hash ring with virtual nodes.
type Ring struct {
	mu           sync.RWMutex
	virtualNodes int
	hashes       []uint64
	hashToNode   map[uint64]string
	weights      map[string]float64
}

// NewRing creates a new consistent hash ring.
func NewRing(virtualNodes int) *Ring {
	if virtualNodes <= 0 {
		virtualNodes = 1
	}
	return &Ring{
		virtualNodes: virtualNodes,
		hashes:       make([]uint64, 0),
		hashToNode:   make(map[uint64]string),
		weights:      make(map[string]float64),
	}
}

// AddNode adds a physical node and its virtual replicas to the ring.
func (r *Ring) AddNode(nodeID string, weight float64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.weights[nodeID]; exists {
		// Re-add with fresh weight without duplicating virtual nodes
		r.removeNodeLocked(nodeID)
	}

	r.weights[nodeID] = weight
	for i := 0; i < r.virtualNodes; i++ {
		// Hash the hash for each replica — produces uniform ring coverage
		key := fmt.Sprintf("%s-%d", nodeID, i)
		h := hashKey(key)
		// rehash to spread replicas further apart
		for k := 0; k < 3; k++ {
			buf := fmt.Sprintf("%d-%d", h, k)
			h = hashKey(buf)
		}
		// handle collision by linear probing
		for {
			if _, exists := r.hashToNode[h]; !exists {
				break
			}
			h++
		}
		r.hashes = append(r.hashes, h)
		r.hashToNode[h] = nodeID
	}
	sort.Slice(r.hashes, func(i, j int) bool { return r.hashes[i] < r.hashes[j] })
}

// RemoveNode removes all virtual replicas of a physical node from the ring.
func (r *Ring) RemoveNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.removeNodeLocked(nodeID)
}

// removeNodeLocked removes all virtual replicas of a physical node from the ring.
// Assumes caller holds the mutex.
func (r *Ring) removeNodeLocked(nodeID string) {
	delete(r.weights, nodeID)
	filtered := make([]uint64, 0, len(r.hashes))
	for _, h := range r.hashes {
		if r.hashToNode[h] == nodeID {
			delete(r.hashToNode, h)
			continue
		}
		filtered = append(filtered, h)
	}
	r.hashes = filtered
}

// GetOwner returns the clockwise owner node for the task ID.
func (r *Ring) GetOwner(taskID string) (string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.hashes) == 0 {
		return "", errors.New("ring is empty")
	}
	target := hashKey(taskID)
	idx := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= target })
	if idx == len(r.hashes) {
		idx = 0
	}
	return r.hashToNode[r.hashes[idx]], nil
}

// GetOwnerSkipOverloaded returns a task owner while skipping overloaded nodes.
func (r *Ring) GetOwnerSkipOverloaded(taskID string, loadMap map[string]float64, threshold float64) (string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.hashes) == 0 {
		return "", errors.New("ring is empty")
	}
	target := hashKey(taskID)
	idx := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= target })
	if idx == len(r.hashes) {
		idx = 0
	}

	minAllowed := 1.0 - threshold
	for step := 0; step < len(r.hashes); step++ {
		h := r.hashes[(idx+step)%len(r.hashes)]
		nodeID := r.hashToNode[h]
		weight := r.weights[nodeID]
		if v, ok := loadMap[nodeID]; ok {
			weight = v
		}
		if weight > minAllowed {
			return nodeID, nil
		}
	}
	return "", errors.New("no eligible owner found")
}

// NodeCount returns number of physical nodes in the ring.
func (r *Ring) NodeCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.weights)
}

func hashKey(key string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return h.Sum64()
}
