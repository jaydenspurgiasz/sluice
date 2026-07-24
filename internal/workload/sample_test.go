package workload

import (
	"math"
	"math/rand"
	"testing"
	"time"
)

func newRNG() *rand.Rand { return rand.New(rand.NewSource(42)) }

func TestServiceTime_NeverBelowFloor(t *testing.T) {
	rng := newRNG()
	for i := 0; i < 5000; i++ {
		d := ServiceTime(rng, 1, 10) // huge stddev relative to mean stresses the floor
		if d < 50*time.Millisecond {
			t.Fatalf("ServiceTime = %v, want >= 50ms floor", d)
		}
	}
}

func TestServiceTime_MeanCloseToTarget(t *testing.T) {
	rng := newRNG()
	const mean, stddev, n = 3.0, 0.5, 20000
	var sum float64
	for i := 0; i < n; i++ {
		sum += ServiceTime(rng, mean, stddev).Seconds()
	}
	got := sum / n
	if math.Abs(got-mean) > 0.1 {
		t.Fatalf("sample mean = %v, want close to %v", got, mean)
	}
}

func TestTokens_AlwaysPositive(t *testing.T) {
	rng := newRNG()
	for i := 0; i < 5000; i++ {
		if v := Tokens(rng, 500); v <= 0 {
			t.Fatalf("Tokens = %v, want > 0", v)
		}
	}
}

func TestTokens_MeanCloseToTarget(t *testing.T) {
	rng := newRNG()
	const mean, n = 500.0, 20000
	var sum float64
	for i := 0; i < n; i++ {
		sum += Tokens(rng, mean)
	}
	got := sum / n
	if math.Abs(got-mean)/mean > 0.1 {
		t.Fatalf("sample mean = %v, want within 10%% of %v", got, mean)
	}
}

func TestTokens_ZeroMeanYieldsZero(t *testing.T) {
	rng := newRNG()
	if v := Tokens(rng, 0); v != 0 {
		t.Fatalf("Tokens(0) = %v, want 0", v)
	}
}

func TestInterArrival_MeanCloseToTarget(t *testing.T) {
	rng := newRNG()
	const ratePerMin, n = 20.0, 20000
	wantMeanSeconds := 60.0 / ratePerMin
	var sum float64
	for i := 0; i < n; i++ {
		sum += InterArrival(rng, ratePerMin).Seconds()
	}
	got := sum / n
	if math.Abs(got-wantMeanSeconds)/wantMeanSeconds > 0.1 {
		t.Fatalf("sample mean interval = %v, want within 10%% of %v", got, wantMeanSeconds)
	}
}

func TestFanout_MeanCloseToTarget(t *testing.T) {
	rng := newRNG()
	const mean, n = 1.3, 20000
	var sum int
	for i := 0; i < n; i++ {
		sum += Fanout(rng, mean)
	}
	got := float64(sum) / n
	if math.Abs(got-mean) > 0.05 {
		t.Fatalf("sample mean = %v, want close to %v", got, mean)
	}
}

func TestFanout_NeverNegative(t *testing.T) {
	rng := newRNG()
	for i := 0; i < 1000; i++ {
		if v := Fanout(rng, -1); v < 0 {
			t.Fatalf("Fanout(-1) = %d, want >= 0", v)
		}
	}
}

func TestInterArrival_NonPositiveRateNeverFiresSoon(t *testing.T) {
	rng := newRNG()
	if d := InterArrival(rng, 0); d < time.Minute {
		t.Fatalf("InterArrival(0) = %v, want a large duration", d)
	}
}
