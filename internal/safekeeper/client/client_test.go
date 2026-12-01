package client

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const start = lsn.Lsn(0x100)

type fixture struct {
	s    *server.Server
	dir  string
	addr string
	g    protocol.Greeting
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{dir: t.TempDir(), g: protocol.Greeting{Tenant: ids.NewTenantID(), Timeline: ids.NewTimelineID()}}
	f.serve(t, "127.0.0.1:0")
	if err := f.s.CreateTimeline(f.g.Tenant, f.g.Timeline, start, 1<<16); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) serve(t *testing.T, addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	f.s = server.New(f.dir, time.Hour)
	go f.s.Serve(ln)
	t.Cleanup(func() { f.s.Close() })
	f.addr = ln.Addr().String()
}

func newClient(t *testing.T, addr string) *Client {
	t.Helper()
	c := New(addr, 5*time.Second)
	t.Cleanup(func() { c.Close() })
	return c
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

func elect(t *testing.T, c *Client, g protocol.Greeting, term uint64) {
	t.Helper()
	if _, err := c.Greeting(g); err != nil {
		t.Fatal(err)
	}
	v, err := c.Vote(protocol.VoteRequest{Term: term})
	if err != nil || !v.Granted {
		t.Fatalf("vote %+v %v", v, err)
	}
	if err := c.Elected(protocol.ProposerElected{Term: term, StartLsn: start, TermHistory: protocol.TermHistory{{Term: term, Lsn: start}}}); err != nil {
		t.Fatal(err)
	}
}

func TestRoundTrips(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	elect(t, c, f.g, 2)
	data := recs(t, 3)
	end := start + lsn.Lsn(len(data))
	resp, err := c.Append(protocol.AppendRequest{Term: 2, BeginLsn: start, CommitLsn: end, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if resp != (protocol.AppendResponse{Term: 2, FlushLsn: end, CommitLsn: end}) {
		t.Fatalf("append %+v", resp)
	}

	buf := make([]byte, 5)
	n, err := c.Read(start, buf)
	if err != nil || n != 5 || !bytes.Equal(buf, data[:5]) {
		t.Fatalf("read %d %v", n, err)
	}
	buf = make([]byte, 1<<10)
	n, err = c.Read(start, buf)
	if err != nil || !bytes.Equal(buf[:n], data) {
		t.Fatalf("read %d %v", n, err)
	}
	if n, err := c.Read(end, buf); n != 0 || err != io.EOF {
		t.Fatalf("read at end: %d %v", n, err)
	}
}

func TestNotGreeted(t *testing.T) {
	c := newClient(t, "127.0.0.1:1")
	if _, err := c.Vote(protocol.VoteRequest{Term: 1}); !errors.Is(err, ErrNotGreeted) {
		t.Fatalf("got %v, want ErrNotGreeted", err)
	}
}

func TestErrorFrameKeepsConnection(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	if _, err := c.Greeting(f.g); err != nil {
		t.Fatal(err)
	}
	conn := c.conn
	_, err := c.Append(protocol.AppendRequest{Term: 1, BeginLsn: start})
	var pe protocol.Error
	if !errors.As(err, &pe) {
		t.Fatalf("got %v, want protocol.Error", err)
	}
	if c.conn != conn {
		t.Fatal("connection dropped on error frame")
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestRegreetOnRedial(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	if _, err := c.Greeting(f.g); err != nil {
		t.Fatal(err)
	}
	c.drop()
	v, err := c.Vote(protocol.VoteRequest{Term: 5})
	if err != nil || !v.Granted {
		t.Fatalf("vote after redial: %+v %v", v, err)
	}
}

func TestServerRestart(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	elect(t, c, f.g, 3)
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 4}); err == nil {
		t.Fatal("vote on dead server succeeded")
	}
	f.serve(t, f.addr)
	v, err := c.Vote(protocol.VoteRequest{Term: 4})
	if err != nil || !v.Granted || v.TermHistory.LastTerm() != 3 {
		t.Fatalf("vote after restart: %+v %v", v, err)
	}
}

func TestRegreetFails(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	if _, err := c.Greeting(f.g); err != nil {
		t.Fatal(err)
	}
	c.greeting.Timeline = ids.NewTimelineID()
	c.drop()
	_, err := c.Vote(protocol.VoteRequest{Term: 1})
	var pe protocol.Error
	if !errors.As(err, &pe) || !bytes.Contains([]byte(pe.Msg), []byte(server.ErrNoTimeline.Error())) {
		t.Fatalf("got %v, want no timeline", err)
	}
	if c.conn != nil {
		t.Fatal("connection kept after failed re-greet")
	}
}

func TestClosed(t *testing.T) {
	f := newFixture(t)
	c := newClient(t, f.addr)
	if _, err := c.Greeting(f.g); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func fake(t *testing.T, reply func(protocol.Message) protocol.Message) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					req, err := protocol.ReadFrame(r)
					if err != nil {
						return
					}
					resp := reply(req)
					if resp == nil {
						io.Copy(io.Discard, r)
						return
					}
					if protocol.WriteFrame(conn, resp) != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func TestWrongResponseType(t *testing.T) {
	addr := fake(t, func(protocol.Message) protocol.Message { return protocol.GreetingResponse{} })
	c := newClient(t, addr)
	if _, err := c.Greeting(protocol.Greeting{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 1}); !errors.Is(err, protocol.ErrBadFrame) {
		t.Fatalf("got %v, want ErrBadFrame", err)
	}
	if c.conn != nil {
		t.Fatal("connection kept after wrong response")
	}
}

func TestTimeout(t *testing.T) {
	addr := fake(t, func(protocol.Message) protocol.Message { return nil })
	c := New(addr, 50*time.Millisecond)
	defer c.Close()
	_, err := c.Greeting(protocol.Greeting{})
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("got %v, want timeout", err)
	}
	if c.conn != nil {
		t.Fatal("connection kept after timeout")
	}
}

func TestReadMaxCapped(t *testing.T) {
	var got protocol.ReadRequest
	addr := fake(t, func(m protocol.Message) protocol.Message {
		if r, ok := m.(protocol.ReadRequest); ok {
			got = r
			return protocol.ReadResponse{Data: []byte{1, 2}}
		}
		return protocol.GreetingResponse{}
	})
	c := newClient(t, addr)
	if _, err := c.Greeting(protocol.Greeting{}); err != nil {
		t.Fatal(err)
	}
	p := make([]byte, protocol.MaxFrameSize)
	n, err := c.Read(start, p)
	if err != nil || n != 2 {
		t.Fatalf("read %d %v", n, err)
	}
	if got.At != start || got.Max != protocol.MaxFrameSize/2 {
		t.Fatalf("request %+v", got)
	}
}
