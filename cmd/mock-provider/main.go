// Command mock-provider simulates a real LLM API's tokens-per-minute quota
// for the evidence-collection benchmarks (B3): it enforces a token-bucket
// budget and returns 429 when a request would exceed it, so
// "provider 429 rate" and "goodput at saturation" are actually measurable
// against a Sluice TokenBudget configured with the same quota.
//
// This is demo/benchmark infrastructure, not part of the Sluice product
// surface: NFR-10's "no external dependencies beyond an existing Prometheus"
// is a claim about the controller, not the reference pipeline used to
// generate evidence for it.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/sluice-dev/sluice/internal/workload"
)

var (
	consumedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "provider_tokens_consumed_total", Help: "Tokens successfully granted by the mock provider.",
	})
	rejected429Total = promauto.NewCounter(prometheus.CounterOpts{
		Name: "provider_429_total", Help: "Requests rejected because the token bucket was exhausted.",
	})
)

type consumeRequest struct {
	Tokens float64 `json:"tokens"`
}

func main() {
	tokensPerMinute := flag.Float64("tokens-per-minute", 400000, "the provider's enforced quota")
	listenAddr := flag.String("listen-addr", ":9091", "address serving /consume, /metrics, /healthz")
	flag.Parse()

	b := workload.NewTokenBucket(*tokensPerMinute)

	mux := http.NewServeMux()
	mux.HandleFunc("/consume", func(w http.ResponseWriter, r *http.Request) {
		var req consumeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Tokens <= 0 {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if b.Take(req.Tokens) {
			consumedTotal.Add(req.Tokens)
			w.WriteHeader(http.StatusOK)
			return
		}
		rejected429Total.Inc()
		w.WriteHeader(http.StatusTooManyRequests)
	})
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	log.Printf("mock-provider: tokensPerMinute=%v listening on %s", *tokensPerMinute, *listenAddr)
	if err := http.ListenAndServe(*listenAddr, mux); err != nil {
		log.Fatal(err)
	}
}
