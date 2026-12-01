package server

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/walstore"
)

func streamFixture(t *testing.T, keepAlive time.Duration) *fixture {
	t.Helper()
	f := &fixture{dir: t.TempDir(), tenant: ids.NewTenantID(), timeline: ids.NewTimelineID(), keepAlive: keepAlive}
	f.serve(t, time.Hour)
	if err := f.s.CreateTimeline(f.tenant, f.timeline, start, segSize); err != nil {
		t.Fatal(err)
	}
	return f
}

func (c *conn) stream(f *fixture, from lsn.Lsn) {
	c.t.Helper()
	want[protocol.GreetingResponse](c.t, c.call(f.greeting()))
	if err := protocol.WriteFrame(c.c, protocol.StartStream{From: from}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *conn) recv() protocol.WalData {
	c.t.Helper()
	m, err := protocol.ReadFrame(c.r)
	if err != nil {
		c.t.Fatal(err)
	}
	return want[protocol.WalData](c.t, m)
}

func (c *conn) append(begin, commit lsn.Lsn, data []byte) {
	c.t.Helper()
	want[protocol.AppendResponse](c.t, c.call(protocol.AppendRequest{Term: 1, BeginLsn: begin, CommitLsn: commit, Data: data}))
}

func wantData(t *testing.T, m protocol.WalData, begin, commit lsn.Lsn, data []byte) {
	t.Helper()
	if m.BeginLsn != begin || m.CommitLsn != commit || !bytes.Equal(m.Data, data) {
		t.Fatalf("got begin=%s commit=%s len=%d, want begin=%s commit=%s len=%d", m.BeginLsn, m.CommitLsn, len(m.Data), begin, commit, len(data))
	}
}

func wantClosed(t *testing.T, c *conn) {
	t.Helper()
	if m, err := protocol.ReadFrame(c.r); !errors.Is(err, io.EOF) {
		t.Fatalf("got %#v %v, want EOF", m, err)
	}
}

func TestStreamCommittedOnly(t *testing.T) {
	f := streamFixture(t, time.Hour)
	p := dial(t, f.addr)
	p.elect(f, 1)
	s := dial(t, f.addr)
	s.stream(f, start)
	data := recs(t, 3)
	two := start + lsn.Lsn(len(recs(t, 2)))
	end := start + lsn.Lsn(len(data))
	p.append(start, start, data)
	p.append(end, two, nil)
	wantData(t, s.recv(), start, two, data[:two-start])
	p.append(end, end, nil)
	wantData(t, s.recv(), two, end, data[two-start:])
}

func TestStreamCatchUpFromMiddle(t *testing.T) {
	f := streamFixture(t, time.Hour)
	p := dial(t, f.addr)
	p.elect(f, 1)
	data := recs(t, 3)
	end := start + lsn.Lsn(len(data))
	p.append(start, end, data)
	one := start + lsn.Lsn(len(recs(t, 1)))
	s := dial(t, f.addr)
	s.stream(f, one)
	wantData(t, s.recv(), one, end, data[one-start:])
}

func TestStreamChunked(t *testing.T) {
	f := streamFixture(t, time.Hour)
	p := dial(t, f.addr)
	p.elect(f, 1)
	var data []byte
	for len(data) <= maxRead {
		data = append(data, recs(t, 1000)...)
	}
	end := start + lsn.Lsn(len(data))
	p.append(start, end, data)
	s := dial(t, f.addr)
	s.stream(f, start)
	var got []byte
	for frames := 0; start+lsn.Lsn(len(got)) < end; frames++ {
		m := s.recv()
		if len(m.Data) > maxRead || len(m.Data) == 0 || m.BeginLsn != start+lsn.Lsn(len(got)) {
			t.Fatalf("frame %d: begin=%s len=%d", frames, m.BeginLsn, len(m.Data))
		}
		got = append(got, m.Data...)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("streamed data differs")
	}
}

func TestStreamKeepAlive(t *testing.T) {
	f := streamFixture(t, 20*time.Millisecond)
	p := dial(t, f.addr)
	p.elect(f, 1)
	s := dial(t, f.addr)
	s.stream(f, start)
	wantData(t, s.recv(), start, start, nil)
	data := recs(t, 2)
	end := start + lsn.Lsn(len(data))
	p.append(start, end, data)
	wantData(t, s.recv(), start, end, data)
	wantData(t, s.recv(), end, end, nil)
}

func TestStreamAheadWaits(t *testing.T) {
	f := streamFixture(t, 20*time.Millisecond)
	p := dial(t, f.addr)
	p.elect(f, 1)
	data := recs(t, 3)
	end := start + lsn.Lsn(len(data))
	one := start + lsn.Lsn(len(recs(t, 1)))
	p.append(start, one, data)
	s := dial(t, f.addr)
	s.stream(f, end)
	wantData(t, s.recv(), end, one, nil)
	p.append(end, end, nil)
	m := s.recv()
	for len(m.Data) == 0 && m.CommitLsn < end {
		m = s.recv()
	}
	wantData(t, m, end, end, nil)
}

func TestStreamFeedback(t *testing.T) {
	f := streamFixture(t, time.Hour)
	s := dial(t, f.addr)
	s.stream(f, start)
	if err := protocol.WriteFrame(s.c, protocol.Feedback{LastReceivedLsn: 0x300, DiskConsistentLsn: 0x280, RemoteConsistentLsn: 0x200}); err != nil {
		t.Fatal(err)
	}
	tl := f.s.timelines[key{f.tenant, f.timeline}]
	deadline := time.Now().Add(5 * time.Second)
	for {
		tl.mu.Lock()
		got := tl.acc.RemoteConsistentLsn()
		tl.mu.Unlock()
		if got == 0x200 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("remote %s, want 0/200", got)
		}
		time.Sleep(time.Millisecond)
	}
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := controlfile.Load(f.s.path(key{f.tenant, f.timeline}))
	if err != nil || st.RemoteConsistentLsn != 0x200 {
		t.Fatalf("persisted remote=%s err=%v", st.RemoteConsistentLsn, err)
	}
}

func TestStreamUnexpectedFrameCloses(t *testing.T) {
	f := streamFixture(t, time.Hour)
	s := dial(t, f.addr)
	s.stream(f, start)
	if err := protocol.WriteFrame(s.c, protocol.VoteRequest{Term: 1}); err != nil {
		t.Fatal(err)
	}
	wantClosed(t, s)
}

func TestStreamOutOfRange(t *testing.T) {
	f := streamFixture(t, time.Hour)
	s := dial(t, f.addr)
	s.stream(f, 1)
	m, err := protocol.ReadFrame(s.r)
	if err != nil {
		t.Fatal(err)
	}
	wantError(t, m, walstore.ErrOutOfRange)
	wantClosed(t, s)
}

func TestStreamNeedsGreeting(t *testing.T) {
	f := streamFixture(t, time.Hour)
	c := dial(t, f.addr)
	wantError(t, c.call(protocol.StartStream{From: start}), ErrNotGreeted)
	want[protocol.GreetingResponse](t, c.call(f.greeting()))
}

func TestStreamEndsOnClose(t *testing.T) {
	f := streamFixture(t, time.Hour)
	s := dial(t, f.addr)
	s.stream(f, start)
	closed := make(chan error, 1)
	go func() { closed <- f.s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung with open stream")
	}
	wantClosed(t, s)
}
