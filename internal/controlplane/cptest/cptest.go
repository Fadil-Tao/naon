package cptest

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	pshttp "github.com/Fadil-Tao/naon/internal/pageserver/httpapi"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenantmanager"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walreceiver"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
	skhttp "github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
)

type Service struct {
	Addr string
	HTTP string
}

type Safekeeper struct {
	Service
	Down atomic.Bool
	srv  *server.Server
	api  *httptest.Server
}

func (s *Safekeeper) Stop() {
	s.api.Close()
	s.srv.Close()
}

type Cluster struct {
	Pageserver  Service
	Safekeepers []*Safekeeper
}

func New(t testing.TB) *Cluster {
	t.Helper()
	c := &Cluster{}
	var receivers []walreceiver.Safekeeper
	for range 3 {
		n := &Safekeeper{srv: server.New(t.TempDir(), 50*time.Millisecond)}
		ln := listen(t)
		n.Addr = ln.Addr().String()
		go n.srv.Serve(ln)
		handler := skhttp.Handler(n.srv)
		n.api = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if n.Down.Load() {
				http.Error(w, `{"msg":"down"}`, http.StatusServiceUnavailable)
				return
			}
			handler.ServeHTTP(w, r)
		}))
		n.HTTP = n.api.URL
		t.Cleanup(n.Stop)
		c.Safekeepers = append(c.Safekeepers, n)
		receivers = append(receivers, walreceiver.Safekeeper{Addr: n.Addr, HTTP: n.HTTP})
	}

	rc := walreceiver.DefaultConfig(receivers)
	rc.Backoff = 20 * time.Millisecond
	manager, err := tenantmanager.Open(context.Background(), t.TempDir(), tenantmanager.Config{
		Timeline:     timeline.DefaultConfig(),
		Dependencies: timeline.Dependencies{Redo: walredo.Patch{}, KeySpace: waldecode.SQLiteKeySpace},
		Receiver:     rc,
	})
	if err != nil {
		t.Fatal(err)
	}
	pages := pageservice.New(func(tenant ids.TenantID, tl ids.TimelineID) (pageservice.Reader, bool) {
		found, ok := manager.Timeline(tenant, tl)
		if !ok {
			return nil, false
		}
		return found, true
	}, 30*time.Second)
	ln := listen(t)
	go pages.Serve(ln)
	api := httptest.NewServer(pshttp.Handler(manager))
	t.Cleanup(func() {
		pages.Close()
		manager.Shutdown(context.Background())
		api.Close()
	})
	c.Pageserver = Service{Addr: ln.Addr().String(), HTTP: api.URL}
	return c
}

func listen(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}
