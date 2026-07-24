package workload

import (
	"testing"
	"time"
)

func TestTokenBucket_GrantsWithinBudget(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewTokenBucketWithClock(1000, func() time.Time { return now })
	if !b.Take(500) {
		t.Fatalf("expected grant within budget")
	}
	if !b.Take(500) {
		t.Fatalf("expected second grant to exhaust the bucket exactly")
	}
}

func TestTokenBucket_RejectsOverBudget(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewTokenBucketWithClock(1000, func() time.Time { return now })
	if !b.Take(1000) {
		t.Fatalf("expected the full bucket to be grantable")
	}
	if b.Take(1) {
		t.Fatalf("expected rejection: bucket is exhausted")
	}
}

func TestTokenBucket_RefillsOverTime(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewTokenBucketWithClock(600, func() time.Time { return now }) // 10 tokens/sec
	if !b.Take(600) {
		t.Fatalf("expected the full bucket to be grantable")
	}
	now = now.Add(30 * time.Second) // should refill 300 tokens
	if b.Take(400) {
		t.Fatalf("expected rejection: only 300 tokens available after 30s")
	}
	if !b.Take(300) {
		t.Fatalf("expected grant of exactly the refilled amount")
	}
}

func TestTokenBucket_RefillCapsAtCapacity(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewTokenBucketWithClock(1000, func() time.Time { return now })
	now = now.Add(time.Hour) // idle for a long time; must not overflow capacity
	if !b.Take(1000) {
		t.Fatalf("expected the bucket to still cap at capacity, not overflow")
	}
	if b.Take(1) {
		t.Fatalf("expected rejection: refill must not exceed capacity")
	}
}
