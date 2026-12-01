package client

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
	"github.com/Fadil-Tao/naon/internal/safekeeper/walstore"
)

func openStream(t *testing.T, addr string, g protocol.Greeting, from lsn.Lsn, timeout time.Duration) *Stream {
	t.Helper()
	s, err := OpenStream(addr, timeout, g.Tenant, g.Timeline, from)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestStream(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	elect(t, c, f.g, 2)
	s := openStream(t, f.addr, f.g, start, 5*time.Second)
	data := recs(t, 3)
	end := start + lsn.Lsn(len(data))
	if _, err := c.Append(protocol.AppendRequest{Term: 2, BeginLsn: start, CommitLsn: end, Data: data}); err != nil {
		t.Fatal(err)
	}
	m, err := s.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if m.BeginLsn != start || m.CommitLsn != end || !bytes.Equal(m.Data, data) {
		t.Fatalf("got begin=%s commit=%s len=%d", m.BeginLsn, m.CommitLsn, len(m.Data))
	}
	if err := s.SendFeedback(protocol.Feedback{RemoteConsistentLsn: end}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recv(); err == nil {
		t.Fatal("Recv after Close succeeded")
	}
}

func TestOpenStreamUnknownTimeline(t *testing.T) {
	f := newFixture(t)
	_, err := OpenStream(f.addr, time.Second, ids.NewTenantID(), ids.NewTimelineID(), start)
	var pe protocol.Error
	if !errors.As(err, &pe) || !strings.Contains(pe.Msg, server.ErrNoTimeline.Error()) {
		t.Fatalf("got %v, want %v", err, server.ErrNoTimeline)
	}
}

func TestOpenStreamDialFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	if _, err := OpenStream(addr, time.Second, ids.NewTenantID(), ids.NewTimelineID(), start); err == nil {
		t.Fatal("dial to closed port succeeded")
	}
}

func TestOpenStreamWrongGreetingReply(t *testing.T) {
	addr := fake(t, func(protocol.Message) protocol.Message { return protocol.VoteResponse{} })
	if _, err := OpenStream(addr, time.Second, ids.NewTenantID(), ids.NewTimelineID(), start); !errors.Is(err, protocol.ErrBadFrame) {
		t.Fatalf("got %v, want ErrBadFrame", err)
	}
}

func TestOpenStreamGreetingTimeout(t *testing.T) {
	addr := fake(t, func(protocol.Message) protocol.Message { return nil })
	_, err := OpenStream(addr, 50*time.Millisecond, ids.NewTenantID(), ids.NewTimelineID(), start)
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("got %v, want timeout", err)
	}
}

func TestStreamRecvError(t *testing.T) {
	f := newFixture(t)
	s := openStream(t, f.addr, f.g, 1, 5*time.Second)
	_, err := s.Recv()
	var pe protocol.Error
	if !errors.As(err, &pe) || !strings.Contains(pe.Msg, walstore.ErrOutOfRange.Error()) {
		t.Fatalf("got %v, want out of range", err)
	}
}

func TestStreamRecvTimeout(t *testing.T) {
	f := newFixture(t)
	s := openStream(t, f.addr, f.g, start, 50*time.Millisecond)
	_, err := s.Recv()
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("got %v, want timeout", err)
	}
}

func TestStreamUnexpectedFrame(t *testing.T) {
	addr := fake(t, func(m protocol.Message) protocol.Message {
		if _, ok := m.(protocol.Greeting); ok {
			return protocol.GreetingResponse{}
		}
		return protocol.ReadResponse{}
	})
	s := openStream(t, addr, protocol.Greeting{}, start, time.Second)
	if _, err := s.Recv(); !errors.Is(err, protocol.ErrBadFrame) {
		t.Fatalf("got %v, want ErrBadFrame", err)
	}
}

func TestOpenStreamClosesOnFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	gotEOF := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			gotEOF <- err
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		r := bufio.NewReader(conn)
		if _, err := protocol.ReadFrame(r); err != nil {
			gotEOF <- err
			return
		}
		protocol.WriteFrame(conn, protocol.VoteResponse{})
		_, err = protocol.ReadFrame(r)
		gotEOF <- err
	}()
	if _, err := OpenStream(ln.Addr().String(), time.Second, ids.NewTenantID(), ids.NewTimelineID(), start); err == nil {
		t.Fatal("OpenStream succeeded")
	}
	if err := <-gotEOF; !errors.Is(err, io.EOF) {
		t.Fatalf("server saw %v, want EOF", err)
	}
}
