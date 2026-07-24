package workload

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
)

// ProviderClient calls the mock rate-limited provider (cmd/mock-provider)
// that stands in for a real LLM API's tokens-per-minute quota. The workload
// calls it once per task's simulated LLM call; a 429 response means the
// provider's shared budget is currently exhausted, which is the real failure
// mode TokenBudget exists to suppress (PRD P2, benchmark B3).
type ProviderClient struct {
	baseURL string
	client  *http.Client
}

func NewProviderClient(baseURL string) *ProviderClient {
	return &ProviderClient{baseURL: baseURL, client: &http.Client{}}
}

// Consume asks the provider for tokens tokens. ok=false with a nil error
// means the provider returned 429 (budget exhausted this window); a non-nil
// error means the provider was unreachable.
func (p *ProviderClient) Consume(ctx context.Context, tokens float64) (ok bool, err error) {
	body := []byte(fmt.Sprintf(`{"tokens":%f}`, tokens))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/consume", bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK, nil
}
