package proposer

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/client"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
)

var _ Safekeeper = (*client.Client)(nil)

func tcpCluster(t *testing.T) []string {
	t.Helper()
	var addrs []string
	for range 3 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s := server.New(t.TempDir(), time.Hour)
		if err := s.CreateTimeline(tenant, timeline, start, 1<<16); err != nil {
			t.Fatal(err)
		}
		go s.Serve(ln)
		t.Cleanup(func() { s.Close() })
		addrs = append(addrs, ln.Addr().String())
	}
	return addrs
}

func dialAll(t *testing.T, addrs []string) []*client.Client {
	t.Helper()
	var cs []*client.Client
	for _, a := range addrs {
		c := client.New(a, 5*time.Second)
		t.Cleanup(func() { c.Close() })
		cs = append(cs, c)
	}
	return cs
}

func asSafekeepers(cs []*client.Client) []Safekeeper {
	sks := make([]Safekeeper, len(cs))
	for i, c := range cs {
		sks[i] = c
	}
	return sks
}

func readAll(t *testing.T, c *client.Client, to lsn.Lsn) []byte {
	t.Helper()
	var out []byte
	buf := make([]byte, 7)
	for at := start; ; {
		n, err := c.Read(at, buf)
		out = append(out, buf[:n]...)
		at += lsn.Lsn(n)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if lsn.Lsn(len(out)) != to-start {
		t.Fatalf("read %d bytes, want %d", len(out), to-start)
	}
	return out
}

func TestOverTCP(t *testing.T) {
	cs := dialAll(t, tcpCluster(t))
	p := elected(t, asSafekeepers(cs))
	var want []byte
	for id := 1; id <= 3; id++ {
		write(t, p, id)
		want = append(want, rec(t, id)...)
	}
	if p.CommitLsn() != at(3) || p.EndLsn() != at(3) {
		t.Fatalf("commit %s end %s, want %s", p.CommitLsn(), p.EndLsn(), at(3))
	}
	for i, c := range cs {
		if got := readAll(t, c, at(3)); !bytes.Equal(got, want) {
			t.Fatalf("safekeeper %d wal differs", i)
		}
	}
}

func TestNewProposerOverTCP(t *testing.T) {
	addrs := tcpCluster(t)
	old := elected(t, asSafekeepers(dialAll(t, addrs)))
	write(t, old, 1)
	write(t, old, 2)

	p := elected(t, asSafekeepers(dialAll(t, addrs)))
	if p.Term() != old.Term()+1 {
		t.Fatalf("term %d, want %d", p.Term(), old.Term()+1)
	}
	if p.EndLsn() != at(2) || p.CommitLsn() != at(2) {
		t.Fatalf("end %s commit %s, want %s", p.EndLsn(), p.CommitLsn(), at(2))
	}
	if _, err := old.Write(rec(t, 9)); err == nil {
		t.Fatal("old proposer still writes")
	}
	write(t, p, 3)
	if p.CommitLsn() != at(3) {
		t.Fatalf("commit %s, want %s", p.CommitLsn(), at(3))
	}
}
