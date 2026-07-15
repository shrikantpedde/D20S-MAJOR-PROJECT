package taskmanager

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

// Lease defines task ownership and expiry metadata.
type Lease struct {
	TaskID      string
	OwnerNodeID string
	ExpiresAt   time.Time
	Nonce       uint64
}

// NewLease creates a lease with crypto-random nonce.
func NewLease(taskID, ownerID string, ttl time.Duration) Lease {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return Lease{
		TaskID:      taskID,
		OwnerNodeID: ownerID,
		ExpiresAt:   time.Now().Add(ttl),
		Nonce:       binary.LittleEndian.Uint64(b[:]),
	}
}

// IsValid returns true if lease belongs to self and has not expired.
func (l Lease) IsValid(selfID string, skewTolerance time.Duration) bool {
	return selfID == l.OwnerNodeID && time.Now().Before(l.ExpiresAt.Add(skewTolerance))
}

// IsExpired returns true if lease expired considering skew tolerance.
func (l Lease) IsExpired(skewTolerance time.Duration) bool {
	return !time.Now().Before(l.ExpiresAt.Add(skewTolerance))
}
