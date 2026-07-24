// Command reference-workload is Sluice's reference fixture (PRD §11): a
// small, framework-agnostic binary standing in for one pipeline stage. It is
// deliberately not any real agent framework: demonstrating Sluice against
// this rather than a single real integration is a more convincing proof of
// the framework-agnostic claim (G5).
//
// Stages are coupled through a shared Redis list per queue: a stage BLPOPs
// its input queue, processes one task at a time (concurrency=1, the pattern
// internal/predict assumes), calls the mock provider to simulate an LLM call
// consuming tokens, and on success RPUSHes a sampled fan-out of tasks onto
// its output queue. This is what makes an upstream completion a real
// downstream arrival -- without it, "predict downstream arrivals from
// upstream completions" (FR-14, benchmark B2) has nothing real to measure,
// since independent per-pod synthetic arrivals never actually depend on one
// another. The stage with no --input-queue is the pipeline's synthetic load
// generator, feeding its own output queue from a Poisson process.
//
// It drains its in-flight task on SIGTERM rather than dying mid-turn, and
// exposes agent_tasks_completed_total, llm_tokens_total, agent_pod_busy,
// agent_tasks_dropped_total, and sluice_demo_queue_depth with pool/pod labels
// matching what Sluice's PromQL queries expect.
package main

import (
	"context"
	"flag"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/sluice-dev/sluice/internal/workload"
)

func main() {
	pool := flag.String("pool", "researcher", "pool label attached to every emitted metric")
	listenAddr := flag.String("listen-addr", ":9090", "address serving /metrics and /healthz")
	redisAddr := flag.String("redis-addr", "redis:6379", "address of the shared Redis backing pipeline queues")
	inputQueue := flag.String("input-queue", "", "Redis list this stage reads from; empty means this stage generates synthetic load instead")
	outputQueue := flag.String("output-queue", "", "Redis list this stage writes fanned-out tasks to; empty means terminal stage")
	arrivalRatePerMin := flag.Float64("arrival-rate-per-min", 20, "load-generator mean arrival rate (only used when --input-queue is empty)")
	serviceTimeMeanSeconds := flag.Float64("service-time-mean-seconds", 3, "mean task processing time")
	serviceTimeStddevSeconds := flag.Float64("service-time-stddev-seconds", 1, "stddev of task processing time")
	tokensPerTask := flag.Float64("tokens-per-task", 500, "mean tokens consumed per task")
	fanoutMean := flag.Float64("fanout-mean", 1.0, "mean number of output tasks produced per completed task")
	providerURL := flag.String("provider-url", "", "base URL of the mock provider; empty disables the provider call and token gating")
	providerMaxRetries := flag.Int("provider-max-retries", 3, "attempts before dropping a task that keeps getting 429'd")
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
	tasksDropped := promauto.NewCounter(prometheus.CounterOpts{
		Name: "agent_tasks_dropped_total", Help: "Tasks dropped after exhausting provider retries (excluded from goodput).", ConstLabels: labels,
	})
	tokensTotal := promauto.NewCounter(prometheus.CounterOpts{
		Name: "llm_tokens_total", Help: "Tokens consumed by this replica.", ConstLabels: labels,
	})
	podBusy := promauto.NewGauge(prometheus.GaugeOpts{
		Name: "agent_pod_busy", Help: "1 while processing a task, 0 while idle.", ConstLabels: labels,
	})
	queueDepth := promauto.NewGauge(prometheus.GaugeOpts{
		Name: "sluice_demo_queue_depth",
		Help: "Depth of this stage's input queue (or synthetic backlog for a load-generator stage), " +
			"shared across all replicas of the pool via Redis -- true aggregate demand, not a per-pod local count.",
		ConstLabels: prometheus.Labels{"pool": *pool, "queue": *pool},
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	defer rdb.Close()

	queueName := *pool
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	var provider *workload.ProviderClient
	if *providerURL != "" {
		provider = workload.NewProviderClient(*providerURL)
	}

	// Load generator: only the stage with no --input-queue runs this. It is a
	// Poisson process pushing directly onto its own queue, so downstream
	// consumption (BLPOP below) sees the exact same shared backlog any other
	// stage's queue would.
	if *inputQueue == "" {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(workload.InterArrival(rng, *arrivalRatePerMin)):
				}
				if err := rdb.RPush(ctx, queueName, "1").Err(); err != nil {
					log.Printf("load generator: rpush failed: %v", err)
				}
			}
		}()
	}

	readQueue := *inputQueue
	if readQueue == "" {
		readQueue = queueName
	}

	// Queue depth poller: reports the shared list length so demand is a
	// pool-wide aggregate, not a per-replica artifact.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if n, err := rdb.LLen(ctx, readQueue).Result(); err == nil {
					queueDepth.Set(float64(n))
				}
			}
		}
	}()

	// Worker: single in-flight task at a time. On SIGTERM the worker stops
	// blocking for new work after its current BLPOP returns, but a task
	// already dequeued always runs to completion -- time.Sleep for the
	// in-flight task is never interrupted -- so a scale-down never loses or
	// duplicates work (FR-4/G4's premise, demonstrated by benchmark B6).
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		for {
			if ctx.Err() != nil {
				return
			}
			// Bounded BLPOP so the worker periodically rechecks ctx.Done()
			// even with no arrivals, rather than blocking forever.
			res, err := rdb.BLPop(ctx, 2*time.Second, readQueue).Result()
			if err == redis.Nil || (err != nil && ctx.Err() != nil) {
				continue
			}
			if err != nil {
				log.Printf("blpop failed: %v", err)
				time.Sleep(time.Second)
				continue
			}
			_ = res // res[0]=queue name, res[1]=payload; payload is a placeholder token

			podBusy.Set(1)
			time.Sleep(workload.ServiceTime(rng, *serviceTimeMeanSeconds, *serviceTimeStddevSeconds))

			tokens := workload.Tokens(rng, *tokensPerTask)
			granted := true
			if provider != nil {
				granted = false
				for attempt := 0; attempt <= *providerMaxRetries; attempt++ {
					ok, perr := provider.Consume(ctx, tokens)
					if perr != nil {
						log.Printf("provider call failed: %v", perr)
						break
					}
					if ok {
						granted = true
						break
					}
					if attempt < *providerMaxRetries {
						time.Sleep(time.Duration(100*(attempt+1)*(attempt+1)) * time.Millisecond)
					}
				}
			}

			if !granted {
				tasksDropped.Inc()
				podBusy.Set(0)
				continue
			}

			tasksCompleted.Inc()
			tokensTotal.Add(tokens)
			podBusy.Set(0)

			if *outputQueue != "" {
				n := workload.Fanout(rng, *fanoutMean)
				for i := 0; i < n; i++ {
					if err := rdb.RPush(ctx, *outputQueue, "1").Err(); err != nil {
						log.Printf("fanout rpush failed: %v", err)
					}
				}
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

	log.Printf("reference-workload: pool=%s pod=%s input=%s output=%s listening on %s",
		*pool, podName, readQueue, *outputQueue, *listenAddr)
	<-ctx.Done()
	log.Println("signal received: draining in-flight task before exit")
	<-workerDone

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("metrics server shutdown: %v", err)
	}
}
