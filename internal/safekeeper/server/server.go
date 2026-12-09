package server

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/acceptor"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/walstore"
)

const maxRead = 1 << 20

var (
	ErrClosed          = errors.New("server: closed")
	ErrNoTimeline      = errors.New("server: timeline not found")
	ErrNoTenant        = errors.New("server: tenant not found")
	ErrNotGreeted      = errors.New("server: greeting required first")
	ErrUnexpectedFrame = errors.New("server: unexpected frame")
)

type key struct {
	tenant   ids.TenantID
	timeline ids.TimelineID
}

type timeline struct {
	mu      sync.Mutex
	acc     *acceptor.Acceptor
	deleted bool
}

type Server struct {
	KeepAlive time.Duration

	dir string

	mu        sync.Mutex
	closed    bool
	timelines map[key]*timeline
	listeners map[net.Listener]struct{}
	conns     map[net.Conn]struct{}
	wg        sync.WaitGroup
	stop      chan struct{}
}

func New(dir string, checkpointEvery time.Duration) *Server {
	s := &Server{
		KeepAlive: time.Second,
		dir:       dir,
		timelines: map[key]*timeline{},
		listeners: map[net.Listener]struct{}{},
		conns:     map[net.Conn]struct{}{},
		stop:      make(chan struct{}),
	}
	s.wg.Go(func() { s.maintain(checkpointEvery) })
	return s
}

func (s *Server) CreateTimeline(tenant ids.TenantID, tl ids.TimelineID, start lsn.Lsn, segSize uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	k := key{tenant, tl}
	acc, err := acceptor.Create(s.path(k), tenant, tl, start, segSize, walstore.WalRecordEnd)
	if err != nil {
		return err
	}
	s.timelines[k] = &timeline{acc: acc}
	return nil
}

func (s *Server) DeleteTimeline(tenant ids.TenantID, tl ids.TimelineID) error {
	k := key{tenant, tl}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	t := s.timelines[k]
	delete(s.timelines, k)
	dir := s.path(k)
	gone := dir + ".deleted"
	err := os.Rename(dir, gone)
	s.mu.Unlock()
	if errors.Is(err, fs.ErrNotExist) && t == nil {
		return fmt.Errorf("%w: %s/%s", ErrNoTimeline, tenant, tl)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if t != nil {
		t.kill()
	}
	return os.RemoveAll(gone)
}

func (s *Server) DeleteTenant(tenant ids.TenantID) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	var doomed []*timeline
	for k, t := range s.timelines {
		if k.tenant == tenant {
			doomed = append(doomed, t)
			delete(s.timelines, k)
		}
	}
	dir := filepath.Join(s.dir, tenant.String())
	gone := dir + ".deleted"
	err := os.Rename(dir, gone)
	s.mu.Unlock()
	if errors.Is(err, fs.ErrNotExist) && len(doomed) == 0 {
		return fmt.Errorf("%w: %s", ErrNoTenant, tenant)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, t := range doomed {
		t.kill()
	}
	return os.RemoveAll(gone)
}

func (t *timeline) kill() {
	t.mu.Lock()
	t.deleted = true
	t.acc.Close()
	t.mu.Unlock()
}

type Status struct {
	Term                uint64
	FlushLsn            lsn.Lsn
	CommitLsn           lsn.Lsn
	RemoteConsistentLsn lsn.Lsn
	LocalStartLsn       lsn.Lsn
	TimelineStartLsn    lsn.Lsn
	TermHistory         protocol.TermHistory
}

// Timelines counts the timelines this safekeeper holds.
func (s *Server) Timelines() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.timelines)
}

func (s *Server) Status(tenant ids.TenantID, tl ids.TimelineID) (Status, error) {
	t, err := s.lookup(key{tenant, tl})
	if err != nil {
		return Status{}, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.deleted {
		return Status{}, fmt.Errorf("%w: %s/%s", ErrNoTimeline, tenant, tl)
	}
	return Status{
		Term:                t.acc.Term(),
		FlushLsn:            t.acc.FlushLsn(),
		CommitLsn:           t.acc.CommitLsn(),
		RemoteConsistentLsn: t.acc.RemoteConsistentLsn(),
		LocalStartLsn:       t.acc.LocalStartLsn(),
		TimelineStartLsn:    t.acc.TimelineStartLsn(),
		TermHistory:         t.acc.TermHistory(),
	}, nil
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
	close(s.stop)
	for ln := range s.listeners {
		ln.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()

	var errs []error
	for _, t := range s.timelines {
		t.mu.Lock()
		errs = append(errs, t.acc.Close())
		t.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (s *Server) handle(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		conn.Close()
	}()
	r := bufio.NewReader(conn)
	var tl *timeline
	for {
		req, err := protocol.ReadFrame(r)
		if err != nil {
			return
		}
		var resp protocol.Message
		if g, ok := req.(protocol.Greeting); ok {
			tl, err = s.lookup(key{g.Tenant, g.Timeline})
			if err == nil {
				resp, err = tl.do(req)
			}
		} else if tl == nil {
			err = ErrNotGreeted
		} else if st, ok := req.(protocol.StartStream); ok {
			s.stream(conn, r, tl, st.From)
			return
		} else {
			resp, err = tl.do(req)
		}
		if err != nil {
			resp = protocol.Error{Msg: err.Error()}
		}
		if err := protocol.WriteFrame(conn, resp); err != nil {
			return
		}
		if errors.Is(err, ErrUnexpectedFrame) {
			return
		}
	}
}

func (s *Server) stream(conn net.Conn, r *bufio.Reader, tl *timeline, pos lsn.Lsn) {
	done := make(chan struct{})
	s.wg.Go(func() {
		defer close(done)
		tl.feedback(r)
	})
	buf := make([]byte, maxRead)
	idle := time.NewTimer(s.KeepAlive)
	defer idle.Stop()
	for {
		data, commit, wait, err := tl.next(pos, buf)
		if err != nil {
			protocol.WriteFrame(conn, protocol.Error{Msg: err.Error()})
			return
		}
		if len(data) == 0 {
			select {
			case <-wait:
				continue
			case <-idle.C:
			case <-done:
				return
			}
		}
		if err := protocol.WriteFrame(conn, protocol.WalData{BeginLsn: pos, CommitLsn: commit, Data: data}); err != nil {
			return
		}
		pos += lsn.Lsn(len(data))
		idle.Reset(s.KeepAlive)
	}
}

func (s *Server) lookup(k key) (*timeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	if t, ok := s.timelines[k]; ok {
		return t, nil
	}
	acc, err := acceptor.Open(s.path(k), walstore.WalRecordEnd)
	if errors.Is(err, controlfile.ErrNotFound) || errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s/%s", ErrNoTimeline, k.tenant, k.timeline)
	}
	if err != nil {
		return nil, err
	}
	t := &timeline{acc: acc}
	s.timelines[k] = t
	return t, nil
}

func (t *timeline) do(req protocol.Message) (protocol.Message, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.deleted {
		return nil, ErrNoTimeline
	}
	switch m := req.(type) {
	case protocol.Greeting:
		return t.acc.Greeting(m)
	case protocol.VoteRequest:
		return t.acc.Vote(m)
	case protocol.ProposerElected:
		return protocol.ElectedResponse{}, t.acc.Elected(m)
	case protocol.AppendRequest:
		return t.acc.Append(m)
	case protocol.ReadRequest:
		buf := make([]byte, min(m.Max, maxRead))
		n, err := t.acc.Read(m.At, buf)
		if errors.Is(err, io.EOF) {
			return protocol.ReadResponse{Data: buf[:n], EOF: true}, nil
		}
		return protocol.ReadResponse{Data: buf[:n]}, err
	default:
		return nil, fmt.Errorf("%w: %T", ErrUnexpectedFrame, req)
	}
}

func (t *timeline) next(pos lsn.Lsn, buf []byte) ([]byte, lsn.Lsn, <-chan struct{}, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.deleted {
		return nil, 0, nil, ErrNoTimeline
	}
	commit, wait := t.acc.CommitLsn(), t.acc.CommitChanged()
	if pos >= commit {
		return nil, commit, wait, nil
	}
	n, err := t.acc.Read(pos, buf[:min(uint64(commit-pos), uint64(len(buf)))])
	if n == 0 {
		return nil, commit, wait, cmp.Or(err, io.ErrNoProgress)
	}
	return buf[:n], commit, wait, nil
}

func (t *timeline) feedback(r *bufio.Reader) {
	for {
		m, err := protocol.ReadFrame(r)
		if err != nil {
			return
		}
		f, ok := m.(protocol.Feedback)
		if !ok {
			return
		}
		t.mu.Lock()
		if !t.deleted {
			t.acc.SetRemoteConsistentLsn(f.RemoteConsistentLsn)
		}
		t.mu.Unlock()
	}
}

func (s *Server) maintain(every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
		}
		s.mu.Lock()
		ts := make([]*timeline, 0, len(s.timelines))
		for _, t := range s.timelines {
			ts = append(ts, t)
		}
		s.mu.Unlock()
		for _, t := range ts {
			t.mu.Lock()
			if !t.deleted {
				t.acc.Trim()
				t.acc.Checkpoint()
			}
			t.mu.Unlock()
		}
	}
}

func (s *Server) path(k key) string {
	return filepath.Join(s.dir, k.tenant.String(), k.timeline.String())
}
