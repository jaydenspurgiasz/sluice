package metrics

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// serveQuery returns an httptest server answering the Prometheus instant-query
// endpoint with body.
func serveQuery(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}))
}

func vectorBody(ts float64, samples ...string) string {
	results := ""
	for i, v := range samples {
		if i > 0 {
			results += ","
		}
		results += fmt.Sprintf(`{"metric":{},"value":[%f,"%s"]}`, ts, v)
	}
	return fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[%s]}}`, results)
}

// A fresh vector is summed across its series.
func TestPrometheus_VectorSum(t *testing.T) {
	now := float64(time.Now().Unix())
	srv := serveQuery(t, 200, vectorBody(now, "3", "4"))
	defer srv.Close()

	src, err := NewPrometheusSource(srv.URL, 2*time.Minute)
	if err != nil {
		t.Fatalf("source: %v", err)
	}
	s, err := src.Query(context.Background(), "up")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !s.Present || s.Value != 7 {
		t.Fatalf("sample = %+v, want present value 7", s)
	}
}

// An empty result is absent (Present=false), not an error — this is how
// Prometheus reports a series gone stale, and the decision core holds on it.
func TestPrometheus_EmptyIsAbsent(t *testing.T) {
	srv := serveQuery(t, 200, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	defer srv.Close()

	src, _ := NewPrometheusSource(srv.URL, 2*time.Minute)
	s, err := src.Query(context.Background(), "up")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if s.Present {
		t.Fatalf("empty result should be Present=false, got %+v", s)
	}
}

// FR-26: a sample whose evaluation timestamp predates the freshness window is
// treated as absent.
func TestPrometheus_StaleIsAbsent(t *testing.T) {
	old := float64(time.Now().Add(-10 * time.Minute).Unix())
	srv := serveQuery(t, 200, vectorBody(old, "5"))
	defer srv.Close()

	src, _ := NewPrometheusSource(srv.URL, 2*time.Minute)
	s, err := src.Query(context.Background(), "up")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if s.Present {
		t.Fatalf("stale sample should be Present=false, got %+v", s)
	}
}

// QueryVector keys results by the "pod" label; series without one are skipped.
func TestPrometheus_QueryVectorKeysByPod(t *testing.T) {
	now := float64(time.Now().Unix())
	body := fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[
		{"metric":{"pod":"researcher-0"},"value":[%f,"1"]},
		{"metric":{"pod":"researcher-1"},"value":[%f,"0"]},
		{"metric":{},"value":[%f,"5"]}
	]}}`, now, now, now)
	srv := serveQuery(t, 200, body)
	defer srv.Close()

	src, _ := NewPrometheusSource(srv.URL, 2*time.Minute)
	got, err := src.QueryVector(context.Background(), "agent_pod_busy")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2 (unlabeled series skipped)", len(got))
	}
	if !got["researcher-0"].Present || got["researcher-0"].Value != 1 {
		t.Fatalf("researcher-0 = %+v, want present value 1", got["researcher-0"])
	}
	if !got["researcher-1"].Present || got["researcher-1"].Value != 0 {
		t.Fatalf("researcher-1 = %+v, want present value 0", got["researcher-1"])
	}
}

// An unreachable/errored backend surfaces as an error so the caller degrades.
func TestPrometheus_ErrorSurfaces(t *testing.T) {
	srv := serveQuery(t, 500, `{"status":"error","errorType":"internal","error":"boom"}`)
	defer srv.Close()

	src, _ := NewPrometheusSource(srv.URL, 2*time.Minute)
	if _, err := src.Query(context.Background(), "up"); err == nil {
		t.Fatalf("expected error from failing backend")
	}
}
