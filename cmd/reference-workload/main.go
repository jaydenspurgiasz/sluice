// Command reference-workload is Sluice's reference fixture (PRD §11): a
// small, framework-agnostic binary that consumes a synthetic queue, sleeps
// for a configurable service-time distribution, emits the metrics
// agent_tasks_completed_total, llm_tokens_total, and agent_pod_busy, and
// drains its in-flight task on SIGTERM rather than dying mid-turn. It is
// deliberately not any real agent framework: demonstrating Sluice against
// this rather than a single real integration is a more convincing proof of
// the framework-agnostic claim (G5).
//
// It generates its own synthetic arrivals rather than reading from an
// external queue (Redis, SQS, ...), so the demo has no dependency beyond
// Prometheus (NFR-10) and stands up in minutes from a fresh clone.
package main

import (
	"context"
	"flag"
	"log"
	"math/rand"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/sluice-dev/sluice/internal/workload"

	"os/signal"
)

func main() {
	pool := flag.String("pool", "researcher", "pool label attached to every emitted metric")
	listenAddr := flag.String("listen-addr", ":9090", "address serving /metrics and /healthz")
	arrivalRatePerMin := flag.Float64("arrival-rate-per-min", 20, "mean synthetic task arrival rate")
	serviceTimeMeanSeconds := flag.Float64("service-time-mean-seconds", 3, "mean task processing time")
	serviceTimeStddevSeconds := flag.Float64("service-time-stddev-seconds", 1, "stddev of task processing time")
	tokensPerTask := flag.Float64("tokens-per-task", 500, "mean tokens consumed per task")
	queueCapacity := flag.Int("queue-capacity", 10000, "max buffered synthetic tasks before arrivals are dropped")
	flag.Parse()

	podName := os.Getenv("POD_NAME")
	if podName == "" {
		if h, err := os.Hostname(); err == nil {
			podName = h
		} else {
			podName = "unknown"
		}
	}
	labels := prometheus.Labels{"pool": *pool, "pod": podName}

	tasksCompleted := promauto.NewCounter(prometheus.CounterOpts{
		Name: "agent_tasks_completed_total", Help: "Tasks completed by this replica.", ConstLabels: labels,
	})
	tokensTotal := promauto.NewCounter(prometheus.CounterOpts{
		Name: "llm_tokens_total", Help: "Tokens consumed by this replica.", ConstLabels: labels,
	})
	podBusy := promauto.NewGauge(prometheus.GaugeOpts{
		Name: "agent_pod_busy", Help: "1 while processing a task, 0 while idle.", ConstLabels: labels,
	})
	queueDepth := promauto.NewGauge(prometheus.GaugeOpts{
		Name: "sluice_demo_queue_depth",
		Help: "Synthetic queue depth backing this pool. Each replica reports its own local " +
			"backlog; a real deployment would back this with a shared queue (e.g. Redis) so " +
			"depth reflects work waiting across all replicas, not just this one.",
		ConstLabels: prometheus.Labels{"pool": *pool, "queue": *pool},
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	queue := make(chan struct{}, *queueCapacity)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	// Arrival generator: a Poisson process feeding the queue.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(workload.InterArrival(rng, *arrivalRatePerMin)):
			}
			select {
			case queue <- struct{}{}:
				queueDepth.Set(float64(len(queue)))
			default:
				// Queue at capacity: drop, mirroring real backpressure.
			}
		}
	}()

	// Worker: single in-flight task at a time. This concurrency=1 pattern is
	// the one Sluice's predictive scaling core assumes (see internal/predict
	// package doc) and the common shape for an agent turn blocked on an LLM
	// call. On SIGTERM the worker stops pulling new tasks but is never
	// interrupted mid-task -- time.Sleep for the in-flight task always
	// completes -- so a scale-down never loses or duplicates work (FR-4/G4's
	// premise, demonstrated by benchmark B6).
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		for {
			select {
			case <-ctx.Done():
				return
			case <-queue:
				queueDepth.Set(float64(len(queue)))
				podBusy.Set(1)
				time.Sleep(workload.ServiceTime(rng, *serviceTimeMeanSeconds, *serviceTimeStddevSeconds))
				tasksCompleted.Inc()
				tokensTotal.Add(workload.Tokens(rng, *tokensPerTask))
				podBusy.Set(0)
			}
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: *listenAddr, Handler: mux}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("metrics server: %v", err)
		}
	}()

	log.Printf("reference-workload: pool=%s pod=%s listening on %s", *pool, podName, *listenAddr)
	<-ctx.Done()
	log.Println("signal received: draining in-flight task before exit")
	<-workerDone

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("metrics server shutdown: %v", err)
	}
}
