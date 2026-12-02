package walreceiver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
)

type statusClient struct {
	http *http.Client
}

func newStatusClient(timeout time.Duration) *statusClient {
	return &statusClient{http: &http.Client{Timeout: timeout}}
}

func (c *statusClient) commitLsn(ctx context.Context, sk Safekeeper, tenant ids.TenantID, timeline ids.TimelineID) (lsn.Lsn, error) {
	url := fmt.Sprintf("%s/v1/tenant/%s/timeline/%s", sk.HTTP, tenant, timeline)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("walreceiver: %s: status %d", url, resp.StatusCode)
	}
	var st httpapi.TimelineStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return 0, fmt.Errorf("walreceiver: %s: %w", url, err)
	}
	return lsn.Parse(st.CommitLsn)
}
