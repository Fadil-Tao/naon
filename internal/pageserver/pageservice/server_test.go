package pageservice

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/key"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
)

type readerFunc func(ctx context.Context, k key.Key, at lsn.Lsn) ([]byte, error)

func (f readerFunc) Get(ctx context.Context, k key.Key, at lsn.Lsn) ([]byte, error) {
	return f(ctx, k, at)
}

type fixture struct {
	s        *Server
	addr     string
	tenant   ids.TenantID
	timeline ids.TimelineID
	hellos   atomic.Int64
}

func newFixture(t *testing.T, r Reader, waitTimeout time.Duration) *fixture {
	t.Helper()
	return newFixtureFor(t, ids.NewTenantID(), ids.NewTimelineID(), r, waitTimeout)
}

func newFixtureFor(t *testing.T, tenant ids.TenantID, timeline ids.TimelineID, r Reader, waitTimeout time.Duration) *fixture {
	t.Helper()
	f := &fixture{tenant: tenant, timeline: timeline}
	f.s = New(func(tenant ids.TenantID, tl ids.TimelineID) (Reader, bool) {
		f.hellos.Add(1)
		if tenant == f.tenant && tl == f.timeline {
			return r, true
		}
		return nil, false
	}, waitTimeout)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go f.s.Serve(ln)
	t.Cleanup(func() { f.s.Close() })
	f.addr = ln.Addr().String()
	return f
}

func (f *fixture) client(t *testing.T) *Client {
	t.Helper()
	c := NewClient(f.addr, 5*time.Second, f.tenant, f.timeline)
	t.Cleanup(func() { c.Close() })
	return c
}

type rawConn struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *rawConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(5 * time.Second))
	return &rawConn{t: t, c: c, r: bufio.NewReader(c)}
}

func (c *rawConn) call(m Message) Message {
	c.t.Helper()
	if err := WriteFrame(c.c, m); err != nil {
		c.t.Fatal(err)
	}
	resp, err := ReadFrame(c.r)
	if err != nil {
		c.t.Fatal(err)
	}
	return resp
}

func wantError(t *testing.T, m Message, substr string) {
	t.Helper()
	e, ok := m.(Error)
	if !ok || !strings.Contains(e.Msg, substr) {
		t.Fatalf("got %#v, want Error containing %q", m, substr)
	}
}

func pages(data map[uint32]string) Reader {
	return readerFunc(func(_ context.Context, k key.Key, at lsn.Lsn) ([]byte, error) {
		pg, _ := waldecode.PageOf(k)
		if d, ok := data[pg]; ok {
			return []byte(d), nil
		}
		return nil, fmt.Errorf("%w: %s @ %s", timeline.ErrNotFound, k, at)
	})
}

func blocking() Reader {
	return readerFunc(func(ctx context.Context, _ key.Key, _ lsn.Lsn) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
}

func TestGetPage(t *testing.T) {
	var gotKey key.Key
	var gotLsn lsn.Lsn
	f := newFixture(t, readerFunc(func(_ context.Context, k key.Key, at lsn.Lsn) ([]byte, error) {
		gotKey, gotLsn = k, at
		return []byte("seven"), nil
	}), time.Second)
	p, err := f.client(t).GetPage(7, 0x160)
	if err != nil || string(p) != "seven" {
		t.Fatalf("got %q %v", p, err)
	}
	if gotKey != waldecode.PageKey(7) || gotLsn != 0x160 {
		t.Fatalf("reader got %s @ %s", gotKey, gotLsn)
	}
}

func TestNotFound(t *testing.T) {
	f := newFixture(t, pages(nil), time.Second)
	if _, err := f.client(t).GetPage(9, 0x160); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
}

func TestReaderErrorKeepsConnection(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	f := newFixture(t, readerFunc(func(context.Context, key.Key, lsn.Lsn) ([]byte, error) {
		if fail.Load() {
			return nil, errors.New("boom")
		}
		return []byte("ok"), nil
	}), time.Second)
	c := f.client(t)
	_, err := c.GetPage(1, 0x160)
	var pe Error
	if !errors.As(err, &pe) || pe.Msg != "get page 1 @ 0/160: boom" {
		t.Fatalf("got %v", err)
	}
	conn := c.conn
	fail.Store(false)
	if p, err := c.GetPage(1, 0x160); err != nil || string(p) != "ok" || c.conn != conn {
		t.Fatalf("got %q %v, same conn %v", p, err, c.conn == conn)
	}
}

func TestGetPageBeforeHello(t *testing.T) {
	f := newFixture(t, pages(nil), time.Second)
	c := dial(t, f.addr)
	wantError(t, c.call(GetPage{Page: 1, Lsn: 0x160}), ErrNotGreeted.Error())
	if _, ok := c.call(Hello{Tenant: f.tenant, Timeline: f.timeline}).(HelloResponse); !ok {
		t.Fatal("hello after error refused")
	}
}

func TestUnknownTimeline(t *testing.T) {
	f := newFixture(t, pages(map[uint32]string{1: "x"}), time.Second)
	c := dial(t, f.addr)
	wantError(t, c.call(Hello{Tenant: f.tenant, Timeline: ids.NewTimelineID()}), ErrNoTimeline.Error())
	wantError(t, c.call(GetPage{Page: 1, Lsn: 0x160}), ErrNotGreeted.Error())

	cl := NewClient(f.addr, time.Second, f.tenant, ids.NewTimelineID())
	_, err := cl.GetPage(1, 0x160)
	var pe Error
	if !errors.As(err, &pe) || !strings.Contains(pe.Msg, ErrNoTimeline.Error()) || cl.conn != nil {
		t.Fatalf("got %v, conn kept %v", err, cl.conn != nil)
	}
}

func TestHelloSwitchesTimeline(t *testing.T) {
	f := newFixture(t, pages(map[uint32]string{1: "x"}), time.Second)
	c := dial(t, f.addr)
	c.call(Hello{Tenant: f.tenant, Timeline: f.timeline})
	wantError(t, c.call(Hello{Tenant: f.tenant, Timeline: ids.NewTimelineID()}), ErrNoTimeline.Error())
	wantError(t, c.call(GetPage{Page: 1, Lsn: 0x160}), ErrNotGreeted.Error())
}

func TestUnexpectedFrameCloses(t *testing.T) {
	f := newFixture(t, pages(nil), time.Second)
	c := dial(t, f.addr)
	wantError(t, c.call(Page{Data: []byte("x")}), errUnexpected.Error())
	if _, err := ReadFrame(c.r); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF", err)
	}
}

func TestBadFrameCloses(t *testing.T) {
	f := newFixture(t, pages(nil), time.Second)
	c := dial(t, f.addr)
	c.c.Write([]byte{0, 0, 0, 0, 1})
	if _, err := ReadFrame(c.r); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF", err)
	}
}

func TestWaitTimeout(t *testing.T) {
	f := newFixture(t, blocking(), 50*time.Millisecond)
	start := time.Now()
	_, err := f.client(t).GetPage(1, 0x160)
	var pe Error
	if !errors.As(err, &pe) || !strings.Contains(pe.Msg, context.DeadlineExceeded.Error()) {
		t.Fatalf("got %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %v", d)
	}
}

func TestCloseCancelsWaiting(t *testing.T) {
	f := newFixture(t, blocking(), time.Hour)
	errc := make(chan error, 1)
	go func() {
		_, err := f.client(t).GetPage(1, 0x160)
		errc <- err
	}()
	time.Sleep(50 * time.Millisecond)
	closed := make(chan struct{})
	go func() {
		f.s.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung")
	}
	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("GetPage succeeded after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("GetPage hung after Close")
	}
}

func TestServeAfterClose(t *testing.T) {
	f := newFixture(t, pages(nil), time.Second)
	f.s.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.Serve(ln); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	if _, err := ln.Accept(); err == nil {
		t.Fatal("listener left open")
	}
}

func TestClientRedialsWithHello(t *testing.T) {
	f := newFixture(t, pages(map[uint32]string{1: "x"}), time.Second)
	c := f.client(t)
	if _, err := c.GetPage(1, 0x160); err != nil {
		t.Fatal(err)
	}
	c.conn.Close()
	if _, err := c.GetPage(1, 0x160); err == nil || c.conn != nil {
		t.Fatalf("broken conn: err %v, conn kept %v", err, c.conn != nil)
	}
	if p, err := c.GetPage(1, 0x160); err != nil || string(p) != "x" {
		t.Fatalf("after redial: %q %v", p, err)
	}
	if n := f.hellos.Load(); n != 2 {
		t.Fatalf("%d hellos, want 2", n)
	}
}

func TestClientDialFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	if _, err := NewClient(addr, time.Second, ids.NewTenantID(), ids.NewTimelineID()).GetPage(1, 0x160); err == nil {
		t.Fatal("dial to closed port succeeded")
	}
}

func fake(t *testing.T, reply func(Message) Message) string {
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
					m, err := ReadFrame(r)
					if err != nil {
						return
					}
					resp := reply(m)
					if resp == nil {
						io.Copy(io.Discard, r)
						return
					}
					if WriteFrame(conn, resp) != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func TestClientWrongHelloResponse(t *testing.T) {
	addr := fake(t, func(Message) Message { return NotFound{} })
	c := NewClient(addr, time.Second, ids.NewTenantID(), ids.NewTimelineID())
	if _, err := c.GetPage(1, 0x160); !errors.Is(err, ErrBadFrame) || c.conn != nil {
		t.Fatalf("got %v, conn kept %v", err, c.conn != nil)
	}
}

func TestClientWrongPageResponse(t *testing.T) {
	addr := fake(t, func(Message) Message { return HelloResponse{} })
	c := NewClient(addr, time.Second, ids.NewTenantID(), ids.NewTimelineID())
	if _, err := c.GetPage(1, 0x160); !errors.Is(err, ErrBadFrame) || c.conn != nil {
		t.Fatalf("got %v, conn kept %v", err, c.conn != nil)
	}
}

func TestClientTimeout(t *testing.T) {
	addr := fake(t, func(Message) Message { return nil })
	c := NewClient(addr, 50*time.Millisecond, ids.NewTenantID(), ids.NewTimelineID())
	_, err := c.GetPage(1, 0x160)
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() || c.conn != nil {
		t.Fatalf("got %v, conn kept %v", err, c.conn != nil)
	}
}
