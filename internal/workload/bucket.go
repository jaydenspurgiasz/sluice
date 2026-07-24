package workload

import (
	"sync"
	"time"
)

// TokenBucket is a simple refilling rate limiter backing the mock provider
// (cmd/mock-provider): it simulates a real LLM API's tokens-per-minute quota
// so benchmark B3 (429 suppression, goodput at saturation) has something real
// to measure against.
type TokenBucket struct {
	mu              sync.Mutex
	tokensPerMinute float64
	available       float64
	lastRefill      time.Time
	now             func() time.Time
}

// NewTokenBucket creates a bucket starting full, at capacity tokensPerMinute.
func NewTokenBucket(tokensPerMinute float64) *TokenBucket {
	return NewTokenBucketWithClock(tokensPerMinute, time.Now)
}

// NewTokenBucketWithClock is NewTokenBucket with an injectable clock, for tests.
func NewTokenBucketWithClock(tokensPerMinute float64, now func() time.Time) *TokenBucket {
	return &TokenBucket{tokensPerMinute: tokensPerMinute, available: tokensPerMinute, lastRefill: now(), now: now}
}

// Take refills based on elapsed time since the last call, then attempts to
// withdraw n tokens. Returns false (no withdrawal made) if insufficient
// tokens are available -- the 429 case.
func (b *TokenBucket) Take(n float64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	elapsedMin := now.Sub(b.lastRefill).Minutes()
	b.lastRefill = now
	b.available += elapsedMin * b.tokensPerMinute
	if b.available > b.tokensPerMinute {
		b.available = b.tokensPerMinute // a token bucket, not an unbounded accumulator
	}
	if b.available >= n {
		b.available -= n
		return true
	}
	return false
}
