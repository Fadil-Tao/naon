package pageservice

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/metrics"
	"github.com/Fadil-Tao/naon/internal/pageserver/key"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
)

var (
	ErrClosed     = errors.New("pageservice: closed")
	ErrNotGreeted = errors.New("pageservice: hello required first")
	ErrNoTimeline = errors.New("pageservice: timeline not found")
	errUnexpected = errors.New("pageservice: unexpected frame")
)

type Reader interface {
	Get(ctx context.Context, k key.Key, at lsn.Lsn) ([]byte, error)
}

type Lookup func(tenant ids.TenantID, timeline ids.TimelineID) (Reader, bool)

type Server struct {
	lookup      Lookup
	waitTimeout time.Duration
	ctx         context.Context
	cancel      context.CancelFunc

	mu        sync.Mutex
	closed    bool
	listeners map[net.Listener]struct{}
	conns     map[net.Conn]struct{}
	wg        sync.WaitGroup
}

func New(lookup Lookup, waitTimeout time.Duration) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		lookup:      lookup,
		waitTimeout: waitTimeout,
		ctx:         ctx,
		cancel:      cancel,
		listeners:   map[net.Listener]struct{}{},
		conns:       map[net.Conn]struct{}{},
	}
}

func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		ln.Close()
		return ErrClosed
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return ErrClosed
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return ErrClosed
		}
		s.conns[conn] = struct{}{}
		s.wg.Go(func() { s.handle(conn) })
		s.mu.Unlock()
	}
}

func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.cancel()
	for ln := range s.listeners {
		ln.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

func (s *Server) handle(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		conn.Close()
	}()
	r := bufio.NewReader(conn)
	var tl Reader
	for {
		req, err := ReadFrame(r)
		if err != nil {
			return
		}
		var resp Message
		switch m := req.(type) {
		case Hello:
			var ok bool
			if tl, ok = s.lookup(m.Tenant, m.Timeline); ok {
				resp = HelloResponse{}
			} else {
				resp = Error{Msg: fmt.Sprintf("%v: %s/%s", ErrNoTimeline, m.Tenant, m.Timeline)}
			}
		case GetPage:
			if tl == nil {
				resp = Error{Msg: ErrNotGreeted.Error()}
			} else {
				resp = s.getPage(tl, m)
			}
		default:
			WriteFrame(conn, Error{Msg: fmt.Sprintf("%v: %T", errUnexpected, req)})
			return
		}
		if err := WriteFrame(conn, resp); err != nil {
			return
		}
	}
}

var getPageSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
	Name: "naon_ps_getpage_seconds", Help: "Time to serve a page read, including waiting for the WAL to arrive.", Buckets: metrics.Seconds,
})

func (s *Server) getPage(tl Reader, m GetPage) Message {
	defer prometheus.NewTimer(getPageSeconds).ObserveDuration()
	ctx, cancel := context.WithTimeout(s.ctx, s.waitTimeout)
	defer cancel()
	page, err := tl.Get(ctx, waldecode.PageKey(m.Page), m.Lsn)
	if errors.Is(err, timeline.ErrNotFound) {
		return NotFound{}
	}
	if err != nil {
		return Error{Msg: fmt.Sprintf("get page %d @ %s: %v", m.Page, m.Lsn, err)}
	}
	return Page{Data: page}
}
