// Package throttle implements a per-entity token bucket.
// Each entity gets its own token pool — one entity being throttled
// has zero effect on any other entity.
package throttle

import (
	"math"
	"sync"
	"time"
)

// Bucket is a thread-safe, in-memory token bucket store.
// Tokens refill continuously based on elapsed time since last access.
type Bucket struct {
	mu         sync.Mutex
	limit      int
	refillRate float64 // tokens per second
	buckets    map[string]*entry
}

type entry struct {
	tokens     float64
	lastRefill time.Time
}

// NewBucket creates a Bucket where each entity starts with `limit` tokens
// and refills at `refillRate` tokens per second.
func NewBucket(limit int, refillRate float64) *Bucket {
	return &Bucket{
		limit:      limit,
		refillRate: refillRate,
		buckets:    make(map[string]*entry),
	}
}

// Consume tries to take `cost` tokens from the bucket for the given entity.
// Returns whether the request is allowed and how many tokens remain.
func (b *Bucket) Consume(entityID string, cost int) (allowed bool, remaining int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	e, ok := b.buckets[entityID]
	if !ok {
		e = &entry{tokens: float64(b.limit), lastRefill: now}
		b.buckets[entityID] = e
	}

	// Refill based on how much time has passed since last request
	elapsed := now.Sub(e.lastRefill).Seconds()
	e.tokens = math.Min(float64(b.limit), e.tokens+elapsed*b.refillRate)
	e.lastRefill = now

	if e.tokens < float64(cost) {
		return false, int(e.tokens)
	}

	e.tokens -= float64(cost)
	return true, int(e.tokens)
}

// Snapshot returns a copy of all entity token counts.
// Used by peer gossip to share state with other nodes.
func (b *Bucket) Snapshot() map[string]float64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	snap := make(map[string]float64, len(b.buckets))
	for id, e := range b.buckets {
		snap[id] = e.tokens
	}
	return snap
}

// Merge applies a peer snapshot — takes the minimum token count per entity.
// This prevents two diverged nodes from both allowing more than the limit.
func (b *Bucket) Merge(peer map[string]float64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for id, peerTokens := range peer {
		if e, ok := b.buckets[id]; ok {
			if peerTokens < e.tokens {
				e.tokens = peerTokens
			}
		}
		// If we don't have the entity yet, peer snapshot doesn't create it —
		// it will be created on first local request.
	}
}

// Tokens returns current token count for an entity. 0 if entity unknown.
func (b *Bucket) Tokens(entityID string) float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if e, ok := b.buckets[entityID]; ok {
		return e.tokens
	}
	return float64(b.limit)
}
