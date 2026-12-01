package server

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
)

func TestStatus(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	p := dial(t, f.addr)
	p.elect(f, 3)
	data := recs(t, 3)
	end := start + lsn.Lsn(len(data))
	p.call(protocol.AppendRequest{Term: 3, BeginLsn: start, CommitLsn: end, Data: data})
	s := dial(t, f.addr)
	s.stream(f, start)
	s.recv()
	if err := protocol.WriteFrame(s.c, protocol.Feedback{RemoteConsistentLsn: start + 1}); err != nil {
		t.Fatal(err)
	}
	want := Status{
		Term:                3,
		FlushLsn:            end,
		CommitLsn:           end,
		RemoteConsistentLsn: start + 1,
		LocalStartLsn:       start,
		TimelineStartLsn:    start,
		TermHistory:         protocol.TermHistory{{Term: 3, Lsn: start}},
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := f.s.Status(f.tenant, f.timeline)
		if err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(got, want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %+v\nwant %+v", got, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStatusUnknownTimeline(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	if _, err := f.s.Status(f.tenant, ids.NewTimelineID()); !errors.Is(err, ErrNoTimeline) {
		t.Fatalf("got %v, want ErrNoTimeline", err)
	}
}

func TestStatusLoadsAfterRestart(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	f.serve(t, time.Hour)
	st, err := f.s.Status(f.tenant, f.timeline)
	if err != nil || st.TimelineStartLsn != start {
		t.Fatalf("status %+v err %v", st, err)
	}
}

func TestStatusAfterClose(t *testing.T) {
	f := newFixture(t, t.TempDir(), time.Hour)
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.Status(f.tenant, f.timeline); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestMaintainTrims(t *testing.T) {
	f := newFixture(t, t.TempDir(), 10*time.Millisecond)
	p := dial(t, f.addr)
	p.elect(f, 1)
	var data []byte
	for len(data) <= segSize {
		data = append(data, recs(t, 1000)...)
	}
	end := start + lsn.Lsn(len(data))
	want[protocol.AppendResponse](t, p.call(protocol.AppendRequest{Term: 1, BeginLsn: start, CommitLsn: end, Data: data}))
	s := dial(t, f.addr)
	s.stream(f, end)
	if err := protocol.WriteFrame(s.c, protocol.Feedback{RemoteConsistentLsn: end}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := f.s.Status(f.tenant, f.timeline)
		if err != nil {
			t.Fatal(err)
		}
		if st.LocalStartLsn == segSize {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("local start %s, want %s", st.LocalStartLsn, lsn.Lsn(segSize))
		}
		time.Sleep(time.Millisecond)
	}
}
