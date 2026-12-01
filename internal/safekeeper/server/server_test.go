package server

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/acceptor"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const (
	start   = lsn.Lsn(0x100)
	segSize = 1 << 20
)

type fixture struct {
	s         *Server
	dir       string
	addr      string
	tenant    ids.TenantID
	timeline  ids.TimelineID
	served    chan error
	keepAlive time.Duration
}

func newFixture(t *testing.T, dir string, every time.Duration) *fixture {
	t.Helper()
	f := &fixture{dir: dir, tenant: ids.NewTenantID(), timeline: ids.NewTimelineID()}
	f.serve(t, every)
	if err := f.s.CreateTimeline(f.tenant, f.timeline, start, segSize); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) serve(t *testing.T, every time.Duration) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := New(f.dir, every)
	if f.keepAlive > 0 {
		s.KeepAlive = f.keepAlive
	}
	served := make(chan error, 1)
	go func() { served <- s.Serve(ln) }()
	t.Cleanup(func() { s.Close() })
	f.s, f.addr, f.served = s, ln.Addr().String(), served
}

func (f *fixture) greeting() protocol.Greeting {
	return protocol.Greeting{Tenant: f.tenant, Timeline: f.timeline}
}

type conn struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(5 * time.Second))
	return &conn{t: t, c: c, r: bufio.NewReader(c)}
}

func (c *conn) call(req protocol.Message) protocol.Message {
	c.t.Helper()
	if err := protocol.WriteFrame(c.c, req); err != nil {
		c.t.Fatal(err)
	}
	resp, err := protocol.ReadFrame(c.r)
	if err != nil {
		c.t.Fatal(err)
	}
	return resp
}

func want[T protocol.Message](t *testing.T, m protocol.Message) T {
	t.Helper()
	v, ok := m.(T)
	if !ok {
		var zero T
		t.Fatalf("got %#v, want %T", m, zero)
	}
	return v
}

func wantError(t *testing.T, m protocol.Message, target error) {
	t.Helper()
	e := want[protocol.Error](t, m)
	if !strings.Contains(e.Msg, target.Error()) {
		t.Fatalf("error %q, want %q", e.Msg, target)
	}
}

func recs(t *testing.T, k int) []byte {
	t.Helper()
	var b []byte
	for i := range k {
		var err error
		if b, err = walrecord.Append(b, walrecord.Commit{TxnID: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func (c *conn) elect(f *fixture, term uint64) {
	c.t.Helper()
	want[protocol.GreetingResponse](c.t, c.call(f.greeting()))
	if v := want[protocol.VoteResponse](c.t, c.call(protocol.VoteRequest{Term: term})); !v.Granted {
		c.t.Fatalf("vote refused: %+v", v)
	}
	h := protocol.TermHistory{{Term: term, Lsn: start}}
	want[protocol.ElectedResponse](c.t, c.call(protocol.ProposerElected{Term: term, StartLsn: start, TermHistory: h}))
}

func TestGreetingRequired(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	wantError(t, c.call(protocol.VoteRequest{Term: 1}), ErrNotGreeted)
	if g := want[protocol.GreetingResponse](t, c.call(f.greeting())); g.Term != 0 {
		t.Fatalf("term %d", g.Term)
	}
	want[protocol.VoteResponse](t, c.call(protocol.VoteRequest{Term: 1}))
}

func TestUnknownTimeline(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	c.elect(f, 1)
	wantError(t, c.call(protocol.Greeting{Tenant: f.tenant, Timeline: ids.NewTimelineID()}), ErrNoTimeline)
	wantError(t, c.call(protocol.VoteRequest{Term: 2}), ErrNotGreeted)
}

func TestErrorKeepsConnection(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	want[protocol.GreetingResponse](t, c.call(f.greeting()))
	wantError(t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: start, Data: recs(t, 1)}), acceptor.ErrNotElected)
	want[protocol.VoteResponse](t, c.call(protocol.VoteRequest{Term: 1}))
}

func TestUnexpectedFrameClosesConnection(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	want[protocol.GreetingResponse](t, c.call(f.greeting()))
	wantError(t, c.call(protocol.GreetingResponse{Term: 9}), ErrUnexpectedFrame)
	if _, err := protocol.ReadFrame(c.r); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF", err)
	}
}

func TestBadFrameClosesConnection(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	if _, err := c.c.Write([]byte{0, 0, 0, 1, 99}); err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.ReadFrame(c.r); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF", err)
	}
}

func TestAppendAndRead(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	c.elect(f, 1)
	data := recs(t, 3)
	end := start + lsn.Lsn(len(data))
	resp := want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: start, CommitLsn: end, Data: data}))
	if resp != (protocol.AppendResponse{Term: 1, FlushLsn: end, CommitLsn: end}) {
		t.Fatalf("append %+v", resp)
	}

	r := want[protocol.ReadResponse](t, c.call(protocol.ReadRequest{At: start, Max: 5}))
	if !bytes.Equal(r.Data, data[:5]) || r.EOF {
		t.Fatalf("read %+v", r)
	}
	r = want[protocol.ReadResponse](t, c.call(protocol.ReadRequest{At: start, Max: 1 << 10}))
	if !bytes.Equal(r.Data, data) || r.EOF {
		t.Fatalf("read %+v", r)
	}
	r = want[protocol.ReadResponse](t, c.call(protocol.ReadRequest{At: end, Max: 1 << 10}))
	if len(r.Data) != 0 || !r.EOF {
		t.Fatalf("read at end %+v", r)
	}
}

func TestTimelineShared(t *testing.T) {
	dir := t.TempDir()
	f := newFixture(t, dir, time.Hour)
	f.s.Close()
	f.serve(t, time.Hour)
	a := dial(t, f.addr)
	a.elect(f, 1)
	data := recs(t, 2)
	end := start + lsn.Lsn(len(data))
	want[protocol.AppendResponse](t, a.call(protocol.AppendRequest{Term: 1, BeginLsn: start, CommitLsn: end, Data: data}))

	b := dial(t, f.addr)
	want[protocol.GreetingResponse](t, b.call(f.greeting()))
	resp := want[protocol.AppendResponse](t, b.call(protocol.AppendRequest{Term: 1, BeginLsn: end}))
	if resp.CommitLsn != end {
		t.Fatalf("second connection sees commit %s, want %s", resp.CommitLsn, end)
	}
}

func TestReadCapped(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	c.elect(f, 1)
	data := recs(t, maxRead/len(recs(t, 1))+10)
	want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: start, Data: data}))
	r := want[protocol.ReadResponse](t, c.call(protocol.ReadRequest{At: start, Max: 4 * maxRead}))
	if len(r.Data) != maxRead || r.EOF || !bytes.Equal(r.Data, data[:maxRead]) {
		t.Fatalf("read %d bytes, eof %v", len(r.Data), r.EOF)
	}
}

func TestReopenAfterRestart(t *testing.T) {
	dir := t.TempDir()
	f := newFixture(t, dir, time.Hour)
	c := dial(t, f.addr)
	c.elect(f, 3)
	data := recs(t, 2)
	end := start + lsn.Lsn(len(data))
	want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 3, BeginLsn: start, CommitLsn: end, Data: data}))
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}

	f.serve(t, time.Hour)
	c = dial(t, f.addr)
	if g := want[protocol.GreetingResponse](t, c.call(f.greeting())); g.Term != 3 {
		t.Fatalf("term %d after restart", g.Term)
	}
	resp := want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 3, BeginLsn: end}))
	if resp != (protocol.AppendResponse{Term: 3, FlushLsn: end, CommitLsn: end}) {
		t.Fatalf("append %+v", resp)
	}
	if err := f.s.CreateTimeline(f.tenant, f.timeline, start, segSize); !errors.Is(err, acceptor.ErrExists) {
		t.Fatalf("create loaded: %v", err)
	}
}

func TestCreateTimelineExists(t *testing.T) {
	dir := t.TempDir()
	f := newFixture(t, dir, time.Hour)
	if err := f.s.CreateTimeline(f.tenant, f.timeline, start, segSize); !errors.Is(err, acceptor.ErrExists) {
		t.Fatalf("create twice: %v", err)
	}
	f.s.Close()
	f.serve(t, time.Hour)
	if err := f.s.CreateTimeline(f.tenant, f.timeline, start, segSize); !errors.Is(err, acceptor.ErrExists) {
		t.Fatalf("create on disk: %v", err)
	}
}

func TestCheckpointPersistsCommit(t *testing.T) {
	f := newFixture(t, t.TempDir(), 5*time.Millisecond)
	c := dial(t, f.addr)
	c.elect(f, 1)
	data := recs(t, 2)
	end := start + lsn.Lsn(len(data))
	want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: start, Data: data}))
	want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: end, CommitLsn: end}))

	path := f.s.path(key{f.tenant, f.timeline})
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := controlfile.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		if st.CommitLsn == end {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("commit on disk %s, want %s", st.CommitLsn, end)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNoCheckpointBeforeTick(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	c.elect(f, 1)
	data := recs(t, 2)
	end := start + lsn.Lsn(len(data))
	want[protocol.AppendResponse](t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: start, CommitLsn: end, Data: data}))
	st, err := controlfile.Load(f.s.path(key{f.tenant, f.timeline}))
	if err != nil {
		t.Fatal(err)
	}
	if st.CommitLsn == end {
		t.Fatal("commit persisted without a tick")
	}
}

func TestClose(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	c := dial(t, f.addr)
	want[protocol.GreetingResponse](t, c.call(f.greeting()))
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-f.served; !errors.Is(err, ErrClosed) {
		t.Fatalf("Serve returned %v", err)
	}
	if _, err := protocol.ReadFrame(c.r); !errors.Is(err, io.EOF) {
		t.Fatalf("open conn: got %v, want EOF", err)
	}
	if err := f.s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := f.s.CreateTimeline(ids.NewTenantID(), ids.NewTimelineID(), start, segSize); !errors.Is(err, ErrClosed) {
		t.Fatalf("CreateTimeline: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.Serve(ln); !errors.Is(err, ErrClosed) {
		t.Fatalf("Serve after Close: %v", err)
	}
	if _, err := ln.Accept(); err == nil {
		t.Fatal("listener left open")
	}
}

func TestConcurrentConnections(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Millisecond)
	var wg sync.WaitGroup
	for i := range 4 {
		c := dial(t, f.addr)
		wg.Go(func() {
			if err := protocol.WriteFrame(c.c, f.greeting()); err != nil {
				t.Error(err)
				return
			}
			if _, err := protocol.ReadFrame(c.r); err != nil {
				t.Error(err)
				return
			}
			for j := range 50 {
				if err := protocol.WriteFrame(c.c, protocol.VoteRequest{Term: uint64(j*4 + i)}); err != nil {
					t.Error(err)
					return
				}
				if _, err := protocol.ReadFrame(c.r); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	c := dial(t, f.addr)
	if g := want[protocol.GreetingResponse](t, c.call(f.greeting())); g.Term != 199 {
		t.Fatalf("term %d, want 199", g.Term)
	}
}
