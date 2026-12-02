package walreceiver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/compute/proposer"
	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/layer/inmemory"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/safekeeper/client"
	"github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const start = lsn.Lsn(0x100)

type batch struct {
	puts []inmemory.Put
	end  lsn.Lsn
}

type fakeTL struct {
	mu                 sync.Mutex
	batches            []batch
	last, disk, remote lsn.Lsn
	putErr             error
}

func newFakeTL() *fakeTL { return &fakeTL{last: start, disk: start, remote: start} }

func (f *fakeTL) PutBatch(puts []inmemory.Put, end lsn.Lsn) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return f.putErr
	}
	f.batches = append(f.batches, batch{puts: puts, end: end})
	f.last = end
	return nil
}

func (f *fakeTL) LastRecordLsn() lsn.Lsn       { f.mu.Lock(); defer f.mu.Unlock(); return f.last }
func (f *fakeTL) DiskConsistentLsn() lsn.Lsn   { f.mu.Lock(); defer f.mu.Unlock(); return f.disk }
func (f *fakeTL) RemoteConsistentLsn() lsn.Lsn { f.mu.Lock(); defer f.mu.Unlock(); return f.remote }

func (f *fakeTL) setRemote(l lsn.Lsn) { f.mu.Lock(); f.remote = l; f.mu.Unlock() }

func (f *fakeTL) puts() []inmemory.Put {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []inmemory.Put
	for _, b := range f.batches {
		out = append(out, b.puts...)
	}
	return out
}

type cluster struct {
	tenant   ids.TenantID
	timeline ids.TimelineID
	srvs     []*server.Server
	sks      []Safekeeper
	p        *proposer.Proposer
}

func newCluster(t *testing.T, keepAlive time.Duration) *cluster {
	t.Helper()
	c := &cluster{tenant: ids.NewTenantID(), timeline: ids.NewTimelineID()}
	var pks []proposer.Safekeeper
	for range 3 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s := server.New(t.TempDir(), 10*time.Millisecond)
		s.KeepAlive = keepAlive
		if err := s.CreateTimeline(c.tenant, c.timeline, start, 1<<16); err != nil {
			t.Fatal(err)
		}
		go s.Serve(ln)
		hs := httptest.NewServer(httpapi.Handler(s))
		t.Cleanup(func() {
			hs.Close()
			s.Close()
		})
		cl := client.New(ln.Addr().String(), 5*time.Second)
		t.Cleanup(func() { cl.Close() })
		c.srvs = append(c.srvs, s)
		c.sks = append(c.sks, Safekeeper{Addr: ln.Addr().String(), HTTP: hs.URL})
		pks = append(pks, cl)
	}
	c.p = proposer.New(c.tenant, c.timeline, pks)
	if err := c.p.Elect(); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *cluster) write(t *testing.T, recs ...walrecord.Record) lsn.Lsn {
	t.Helper()
	var b []byte
	for _, r := range append(recs, walrecord.Commit{TxnID: 1}) {
		var err error
		if b, err = walrecord.Append(b, r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.p.Write(b); err != nil {
		t.Fatal(err)
	}
	end, err := c.p.Write(nil)
	if err != nil {
		t.Fatal(err)
	}
	return end
}

func (c *cluster) remote(t *testing.T, i int) lsn.Lsn {
	t.Helper()
	st, err := c.srvs[i].Status(c.tenant, c.timeline)
	if err != nil {
		t.Fatal(err)
	}
	return st.RemoteConsistentLsn
}

func image(page uint32) walrecord.PageImage {
	return walrecord.PageImage{Page: page, Data: []byte{byte(page), 1, 2, 3}}
}

func fastConfig(sks []Safekeeper) Config {
	cfg := DefaultConfig(sks)
	cfg.Timeout = time.Second
	cfg.CheckEvery = 20 * time.Millisecond
	cfg.Backoff = 20 * time.Millisecond
	return cfg
}

func run(t *testing.T, c *cluster, tl Timeline, cfg Config) (context.CancelFunc, <-chan error) {
	t.Helper()
	tenant, timeline := ids.NewTenantID(), ids.NewTimelineID()
	if c != nil {
		tenant, timeline = c.tenant, c.timeline
	}
	r := New(tenant, timeline, tl, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		done <- r.Run(ctx)
		close(finished)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})
	return cancel, done
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitLast(t *testing.T, tl *fakeTL, want lsn.Lsn) {
	t.Helper()
	eventually(t, "last_record_lsn "+want.String(), func() bool { return tl.LastRecordLsn() == want })
}

func wantErr(t *testing.T, done <-chan error, target error) error {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, target) {
			t.Fatalf("Run returned %v, want %v", err, target)
		}
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	return nil
}

func TestIngest(t *testing.T) {
	c := newCluster(t, time.Hour)
	tl := newFakeTL()
	cfg := fastConfig(c.sks)
	cfg.Backoff = time.Minute
	run(t, c, tl, cfg)
	waitLast(t, tl, c.write(t, image(1), image(2)))
	end := c.write(t, image(3))
	waitLast(t, tl, end)
	puts := tl.puts()
	if len(puts) != 3 {
		t.Fatalf("got %d puts, want 3", len(puts))
	}
	prev := start
	for i, p := range puts {
		if pg, ok := waldecode.PageOf(p.Key); !ok || pg != uint32(i+1) || p.Lsn <= prev || p.Lsn >= end {
			t.Fatalf("put %d: page %d lsn %s", i, pg, p.Lsn)
		}
		prev = p.Lsn
	}
}

func TestIngestPartialRecord(t *testing.T) {
	tl := newFakeTL()
	r := New(ids.NewTenantID(), ids.NewTimelineID(), tl, DefaultConfig(nil))
	dec, err := waldecode.NewSQLite(start)
	if err != nil {
		t.Fatal(err)
	}
	one, _ := walrecord.Append(nil, image(1))
	data, _ := walrecord.Append(one, walrecord.Commit{TxnID: 1})
	cut := len(one) + 5
	if err := r.ingest(dec, data[:cut]); err != nil {
		t.Fatal(err)
	}
	if len(tl.batches) != 1 || tl.batches[0].end != start+lsn.Lsn(len(one)) || len(tl.batches[0].puts) != 1 {
		t.Fatalf("after first half: %+v", tl.batches)
	}
	if err := r.ingest(dec, data[cut:]); err != nil {
		t.Fatal(err)
	}
	if len(tl.batches) != 2 || tl.batches[1].end != start+lsn.Lsn(len(data)) || len(tl.batches[1].puts) != 0 {
		t.Fatalf("commit-only batch: %+v", tl.batches)
	}
	if err := r.ingest(dec, nil); err != nil || len(tl.batches) != 2 {
		t.Fatalf("empty feed: %d batches, err %v", len(tl.batches), err)
	}
}

func TestResumeFromLastRecord(t *testing.T) {
	c := newCluster(t, time.Hour)
	first := c.write(t, image(1), image(2))
	tl := newFakeTL()
	tl.last = first
	end := c.write(t, image(3))
	run(t, c, tl, fastConfig(c.sks))
	waitLast(t, tl, end)
	puts := tl.puts()
	if pg, _ := waldecode.PageOf(puts[0].Key); len(puts) != 1 || pg != 3 {
		t.Fatalf("got %d puts, first page %d; want only page 3", len(puts), pg)
	}
}

func TestFeedbackReachesSafekeeper(t *testing.T) {
	c := newCluster(t, 20*time.Millisecond)
	tl := newFakeTL()
	run(t, c, tl, fastConfig(c.sks))
	end := c.write(t, image(1))
	waitLast(t, tl, end)
	tl.setRemote(end)
	eventually(t, "remote_consistent_lsn on a safekeeper", func() bool {
		for i := range c.srvs {
			if c.remote(t, i) == end {
				return true
			}
		}
		return false
	})
}

func TestFailover(t *testing.T) {
	c := newCluster(t, 20*time.Millisecond)
	tl := newFakeTL()
	run(t, c, tl, fastConfig(c.sks))
	end := c.write(t, image(1))
	waitLast(t, tl, end)
	tl.setRemote(end)
	connected := -1
	eventually(t, "feedback", func() bool {
		for i := range c.srvs {
			if c.remote(t, i) == end {
				connected = i
				return true
			}
		}
		return false
	})
	c.srvs[connected].Close()
	end = c.write(t, image(2))
	waitLast(t, tl, end)
}

func TestIngestErrorStopsRun(t *testing.T) {
	c := newCluster(t, time.Hour)
	tl := newFakeTL()
	boom := errors.New("boom")
	tl.putErr = boom
	_, done := run(t, c, tl, fastConfig(c.sks))
	c.write(t, image(1))
	if err := wantErr(t, done, ErrIngest); !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
}

func TestCorruptWalStopsRun(t *testing.T) {
	c := newCluster(t, time.Hour)
	tl := newFakeTL()
	_, done := run(t, c, tl, fastConfig(c.sks))
	if _, err := c.p.Write(make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.p.Write(nil); err != nil {
		t.Fatal(err)
	}
	if err := wantErr(t, done, ErrIngest); !errors.Is(err, walrecord.ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestCancelStopsBlockedRun(t *testing.T) {
	c := newCluster(t, time.Hour)
	tl := newFakeTL()
	cfg := fastConfig(c.sks)
	cfg.Timeout = time.Minute
	cancel, done := run(t, c, tl, cfg)
	time.Sleep(100 * time.Millisecond)
	cancel()
	wantErr(t, done, context.Canceled)
}

type statusServer struct {
	commit atomic.Uint64
	hits   atomic.Int64
	fail   atomic.Bool
	open   atomic.Int64
	url    string
}

func newStatusServer(t *testing.T, commit lsn.Lsn) *statusServer {
	t.Helper()
	s := &statusServer{}
	s.commit.Store(uint64(commit))
	hs := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.hits.Add(1)
		if s.fail.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(httpapi.TimelineStatus{CommitLsn: lsn.Lsn(s.commit.Load()).String()})
	}))
	hs.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		switch st {
		case http.StateNew:
			s.open.Add(1)
		case http.StateClosed, http.StateHijacked:
			s.open.Add(-1)
		}
	}
	hs.Start()
	t.Cleanup(hs.Close)
	s.url = hs.URL
	return s
}

func TestPick(t *testing.T) {
	a, b, c, down := newStatusServer(t, 0x300), newStatusServer(t, 0x500), newStatusServer(t, 0x500), newStatusServer(t, 0x900)
	down.fail.Store(true)
	sks := []Safekeeper{{Addr: "a", HTTP: a.url}, {Addr: "down", HTTP: down.url}, {Addr: "b", HTTP: b.url}, {Addr: "c", HTTP: c.url}}
	r := New(ids.NewTenantID(), ids.NewTimelineID(), newFakeTL(), DefaultConfig(sks))
	if sk, err := r.pick(context.Background()); err != nil || sk.Addr != "b" {
		t.Fatalf("picked %q %v, want b", sk.Addr, err)
	}
	for _, s := range []*statusServer{a, b, c} {
		s.fail.Store(true)
	}
	if _, err := r.pick(context.Background()); !errors.Is(err, ErrNoSafekeeper) {
		t.Fatalf("got %v, want ErrNoSafekeeper", err)
	}
}

func TestBackoffWhenNoSafekeeper(t *testing.T) {
	s := newStatusServer(t, 0)
	s.fail.Store(true)
	cfg := fastConfig([]Safekeeper{{Addr: "127.0.0.1:1", HTTP: s.url}})
	cfg.Backoff = 100 * time.Millisecond
	cancel, done := run(t, nil, newFakeTL(), cfg)
	time.Sleep(350 * time.Millisecond)
	cancel()
	wantErr(t, done, context.Canceled)
	if n := s.hits.Load(); n < 2 || n > 6 {
		t.Fatalf("%d status requests in 350ms with 100ms backoff", n)
	}
}

func TestRunClosesIdleStatusConnections(t *testing.T) {
	s := newStatusServer(t, start)
	cancel, done := run(t, nil, newFakeTL(), fastConfig([]Safekeeper{{Addr: "127.0.0.1:1", HTTP: s.url}}))
	eventually(t, "status request", func() bool { return s.hits.Load() >= 2 })
	if s.open.Load() == 0 {
		t.Fatal("expected a pooled status connection while running")
	}
	cancel()
	wantErr(t, done, context.Canceled)
	eventually(t, "idle status connections closed", func() bool { return s.open.Load() == 0 })
}

func TestSwitchOnLag(t *testing.T) {
	c := newCluster(t, 20*time.Millisecond)
	st := []*statusServer{newStatusServer(t, 0x200), newStatusServer(t, 0x100), newStatusServer(t, 0)}
	st[2].fail.Store(true)
	sks := make([]Safekeeper, 3)
	for i := range sks {
		sks[i] = Safekeeper{Addr: c.sks[i].Addr, HTTP: st[i].url}
	}
	cfg := fastConfig(sks)
	cfg.MaxLag = 64
	cfg.Backoff = time.Minute
	tl := newFakeTL()
	tl.remote = 0x110
	run(t, c, tl, cfg)
	eventually(t, "connected to sk0", func() bool { return c.remote(t, 0) == 0x110 })

	st[0].commit.Store(0x100)
	st[1].commit.Store(0x100 + 64)
	time.Sleep(200 * time.Millisecond)
	if c.remote(t, 1) != start {
		t.Fatal("switched with lag equal to MaxLag")
	}
	st[1].commit.Store(0x100 + 72)
	eventually(t, "switch to sk1", func() bool { return c.remote(t, 1) == 0x110 })
}

type fakeStream struct {
	conns     atomic.Int64
	feedbacks chan protocol.Feedback
	addr      string
}

func newFakeStream(t *testing.T, offset lsn.Lsn) *fakeStream {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := &fakeStream{feedbacks: make(chan protocol.Feedback, 16), addr: ln.Addr().String()}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			f.conns.Add(1)
			go func() {
				defer conn.Close()
				r := bufio.NewReader(conn)
				if _, err := protocol.ReadFrame(r); err != nil {
					return
				}
				protocol.WriteFrame(conn, protocol.GreetingResponse{})
				m, err := protocol.ReadFrame(r)
				if err != nil {
					return
				}
				from := m.(protocol.StartStream).From
				protocol.WriteFrame(conn, protocol.WalData{BeginLsn: from + offset, CommitLsn: from})
				for {
					m, err := protocol.ReadFrame(r)
					if err != nil {
						return
					}
					select {
					case f.feedbacks <- m.(protocol.Feedback):
					default:
					}
				}
			}()
		}
	}()
	return f
}

func TestFeedbackFields(t *testing.T) {
	fs := newFakeStream(t, 0)
	st := newStatusServer(t, start)
	tl := newFakeTL()
	tl.last, tl.disk, tl.remote = 0x300, 0x200, 0x180
	run(t, nil, tl, fastConfig([]Safekeeper{{Addr: fs.addr, HTTP: st.url}}))
	select {
	case fb := <-fs.feedbacks:
		want := protocol.Feedback{LastReceivedLsn: 0x300, DiskConsistentLsn: 0x200, RemoteConsistentLsn: 0x180}
		if fb != want {
			t.Fatalf("got %+v, want %+v", fb, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no feedback")
	}
}

func TestUnexpectedLsnReconnects(t *testing.T) {
	fs := newFakeStream(t, 8)
	st := newStatusServer(t, start)
	tl := newFakeTL()
	_, done := run(t, nil, tl, fastConfig([]Safekeeper{{Addr: fs.addr, HTTP: st.url}}))
	eventually(t, "reconnect", func() bool { return fs.conns.Load() >= 3 })
	select {
	case err := <-done:
		t.Fatalf("Run returned %v", err)
	default:
	}
	if len(tl.puts()) != 0 || len(fs.feedbacks) != 0 {
		t.Fatal("data or feedback after a position mismatch")
	}
}
