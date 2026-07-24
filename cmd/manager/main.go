// Command manager runs the Sluice controller.
package main

import (
	"flag"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/scale"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	sluicev1alpha1 "github.com/sluice-dev/sluice/api/v1alpha1"
	"github.com/sluice-dev/sluice/internal/controller"
	"github.com/sluice-dev/sluice/internal/metrics"
)

var setupLog = ctrl.Log.WithName("setup")

func main() {
	var (
		metricsAddr          string
		probeAddr            string
		enableLeaderElection bool
		prometheusURL        string
		freshness            time.Duration
		reconcileInterval    time.Duration
	)
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address the controller metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true,
		"Enable leader election to ensure a single active controller (NFR-3).")
	flag.StringVar(&prometheusURL, "prometheus-url", "http://prometheus-operated.monitoring:9090",
		"Base URL of the Prometheus HTTP API.")
	flag.DurationVar(&freshness, "metric-freshness", 2*time.Minute,
		"Samples older than this are treated as absent (FR-26).")
	flag.DurationVar(&reconcileInterval, "reconcile-interval", 15*time.Second,
		"Steady-state reconcile cadence (NFR-6).")
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	restConfig := ctrl.GetConfigOrDie()

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 runtimeScheme(),
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "sluice.sluice.dev",
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	scaleClient, mapper, err := newScaleClient(restConfig)
	if err != nil {
		setupLog.Error(err, "unable to build scale client")
		os.Exit(1)
	}

	promSource, err := metrics.NewPrometheusSource(prometheusURL, freshness)
	if err != nil {
		setupLog.Error(err, "unable to build prometheus source")
		os.Exit(1)
	}

	if err := (&controller.AgentPoolReconciler{
		Client:          mgr.GetClient(),
		Scales:          scaleClient,
		RESTMapper:      mapper,
		Metrics:         promSource,
		Recorder:        mgr.GetEventRecorderFor("sluice"),
		Now:             time.Now,
		RequeueInterval: reconcileInterval,
		TargetBackoff:   30 * time.Second,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "AgentPool")
		os.Exit(1)
	}

	if err := (&controller.TokenBudgetReconciler{
		Client:          mgr.GetClient(),
		RequeueInterval: reconcileInterval,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "TokenBudget")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// runtimeScheme registers only v1alpha1's Go types. The v1 group version
// (api/v1) is a type alias promoted to sluice.dev/v1 at the CRD level with an
// identical schema and no conversion webhook (see api/v1/groupversion_info.go
// and NFR-9 in the README): the API server itself serves both versions from
// one storage version (v1alpha1) with no field translation required.
//
// Deliberately not registered here: registering the same aliased Go type
// under two GroupVersionKinds on one scheme makes reverse lookups
// (Scheme.ObjectKinds, used by the typed client on Create/Update) ambiguous
// unless version priority is set and verified end-to-end against a live
// apiserver -- which this environment cannot do (see README's testing
// notes). The manager only ever needs to read and write via v1alpha1 Go
// types; it has no need to be scheme-aware of v1 for the API server to serve
// v1 correctly to other clients.
func runtimeScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(sluicev1alpha1.AddToScheme(scheme))
	return scheme
}

// newScaleClient builds a polymorphic scale client and RESTMapper from the
// rest config, used to read and write any target's /scale subresource.
func newScaleClient(cfg *rest.Config) (scale.ScalesGetter, *restmapper.DeferredDiscoveryRESTMapper, error) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	cached := memory.NewMemCacheClient(dc)
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(cached)

	scaleKindResolver := scale.NewDiscoveryScaleKindResolver(dc)
	scaleClient, err := scale.NewForConfig(cfg, mapper, dynamic.LegacyAPIPathResolverFunc, scaleKindResolver)
	if err != nil {
		return nil, nil, err
	}
	return scaleClient, mapper, nil
}
