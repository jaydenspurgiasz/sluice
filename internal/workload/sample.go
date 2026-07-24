// Package workload provides the synthetic load-generation primitives used by
// the Sluice reference workload (cmd/reference-workload) -- the small,
// framework-agnostic fixture that substantiates the "zero code changes"
// claim (G5) by demonstrating Sluice against a workload that is not any real
// agent framework, per the validation plan (PRD §11).
package workload

import (
	"math"
	"math/rand"
	"time"
)

// ServiceTime samples one task's processing duration from a normal
// distribution truncated at a small positive floor, so a large stddev cannot
// produce a negative or zero duration.
func ServiceTime(rng *rand.Rand, meanSeconds, stddevSeconds float64) time.Duration {
	const floor = 0.05
	v := rng.NormFloat64()*stddevSeconds + meanSeconds
	if v < floor {
		v = floor
	}
	return time.Duration(v * float64(time.Second))
}

// Tokens samples one task's token consumption, log-normally distributed
// around meanTokens so it is always positive and right-skewed like real LLM
// call sizes.
func Tokens(rng *rand.Rand, meanTokens float64) float64 {
	if meanTokens <= 0 {
		return 0
	}
	// For X ~ LogNormal(mu, sigma), E[X] = exp(mu + sigma^2/2). Fix sigma at a
	// moderate, realistic spread and solve mu so the sampled mean matches
	// meanTokens.
	const sigma = 0.4
	mu := math.Log(meanTokens) - sigma*sigma/2
	return math.Exp(rng.NormFloat64()*sigma + mu)
}

// Fanout samples an integer number of downstream tasks produced by one
// completed upstream task, averaging to fanoutMean over many samples via
// randomized rounding (e.g. a mean of 1.3 yields 1 seventy percent of the
// time and 2 the rest). This gives the downstream predictor real, learnable
// but not perfectly noise-free signal -- coupling pipeline stages through
// this is what lets an upstream surge become a downstream arrival surge
// (PRD's B2 scenario), unlike per-stage independent synthetic arrivals.
func Fanout(rng *rand.Rand, fanoutMean float64) int {
	if fanoutMean < 0 {
		fanoutMean = 0
	}
	whole := int(fanoutMean)
	frac := fanoutMean - float64(whole)
	if rng.Float64() < frac {
		whole++
	}
	return whole
}

// InterArrival samples the wait until the next synthetic task arrival from an
// exponential distribution, making arrivals a Poisson process at the given
// mean rate per minute.
func InterArrival(rng *rand.Rand, ratePerMinute float64) time.Duration {
	if ratePerMinute <= 0 {
		return time.Hour // effectively never, without a zero/negative duration
	}
	meanSeconds := 60.0 / ratePerMinute
	return time.Duration(rng.ExpFloat64() * meanSeconds * float64(time.Second))
}
