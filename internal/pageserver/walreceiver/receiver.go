package walreceiver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/layer/inmemory"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/safekeeper/client"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
)

var (
	ErrIngest        = errors.New("walreceiver: ingest failed")
	ErrNoSafekeeper  = errors.New("walreceiver: no safekeeper reachable")
	errSwitch        = errors.New("walreceiver: switching safekeeper")
	errUnexpectedLsn = errors.New("walreceiver: unexpected WAL position")
)

type Timeline interface {
	PutBatch(puts []inmemory.Put, endLsn lsn.Lsn) error
	LastRecordLsn() lsn.Lsn
	DiskConsistentLsn() lsn.Lsn
	RemoteConsistentLsn() lsn.Lsn
}

type Safekeeper struct {
	Addr string
	HTTP string
}

type Config struct {
	Safekeepers []Safekeeper
	Timeout     time.Duration
	CheckEvery  time.Duration
	MaxLag      uint64
	Backoff     time.Duration
	NewDecoder  func(start lsn.Lsn) (waldecode.Decoder, error)
}

func DefaultConfig(sks []Safekeeper) Config {
	return Config{
		Safekeepers: sks,
		Timeout:     5 * time.Second,
		CheckEvery:  10 * time.Second,
		MaxLag:      10 << 20,
		Backoff:     time.Second,
		NewDecoder:  func(start lsn.Lsn) (waldecode.Decoder, error) { return waldecode.NewSQLite(start) },
	}
}

type Receiver struct {
	tenant   ids.TenantID
	timeline ids.TimelineID
	tl       Timeline
	cfg      Config
	status   *statusClient
}

func New(tenant ids.TenantID, timeline ids.TimelineID, tl Timeline, cfg Config) *Receiver {
	return &Receiver{tenant: tenant, timeline: timeline, tl: tl, cfg: cfg, status: newStatusClient(cfg.Timeout)}
}

func (r *Receiver) Run(ctx context.Context) error {
	defer r.status.http.CloseIdleConnections()
	for {
		sk, err := r.pick(ctx)
		if err == nil {
			err = r.session(ctx, sk)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrIngest) {
			return err
		}
		if errors.Is(err, errSwitch) {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.cfg.Backoff):
		}
	}
}

func (r *Receiver) pick(ctx context.Context) (Safekeeper, error) {
	best, bestCommit := -1, lsn.Lsn(0)
	for i, sk := range r.cfg.Safekeepers {
		commit, err := r.status.commitLsn(ctx, sk, r.tenant, r.timeline)
		if err != nil {
			continue
		}
		if best < 0 || commit > bestCommit {
			best, bestCommit = i, commit
		}
	}
	if best < 0 {
		return Safekeeper{}, ErrNoSafekeeper
	}
	return r.cfg.Safekeepers[best], nil
}

func (r *Receiver) session(ctx context.Context, sk Safekeeper) error {
	start := r.tl.LastRecordLsn()
	dec, err := r.cfg.NewDecoder(start)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrIngest, err)
	}
	s, err := client.OpenStream(sk.Addr, r.cfg.Timeout, r.tenant, r.timeline, start)
	if err != nil {
		return err
	}
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { s.Close() })
	defer stop()

	pos := start
	lastCheck := time.Now()
	for {
		m, err := s.Recv()
		if err != nil {
			return err
		}
		if m.BeginLsn != pos {
			return fmt.Errorf("%w: got %s, want %s", errUnexpectedLsn, m.BeginLsn, pos)
		}
		if len(m.Data) > 0 {
			pos += lsn.Lsn(len(m.Data))
			if err := r.ingest(dec, m.Data); err != nil {
				return err
			}
		}
		if err := s.SendFeedback(r.feedback()); err != nil {
			return err
		}
		if time.Since(lastCheck) >= r.cfg.CheckEvery {
			lastCheck = time.Now()
			if r.behind(ctx, sk, m.CommitLsn) {
				return errSwitch
			}
		}
	}
}

func (r *Receiver) ingest(dec waldecode.Decoder, data []byte) error {
	dec.Feed(data)
	var puts []inmemory.Put
	var end lsn.Lsn
	for {
		b, ok, err := dec.Next()
		if err != nil {
			return fmt.Errorf("%w: %w", ErrIngest, err)
		}
		if !ok {
			break
		}
		puts = append(puts, b.Puts...)
		end = b.EndLsn
	}
	if end == 0 {
		return nil
	}
	if err := r.tl.PutBatch(puts, end); err != nil {
		return fmt.Errorf("%w: %w", ErrIngest, err)
	}
	walIngested.WithLabelValues(r.tenant.String(), r.timeline.String()).Add(float64(len(data)))
	return nil
}

var walIngested = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "naon_ps_wal_ingested_bytes_total", Help: "WAL bytes ingested from the safekeepers.",
}, []string{"tenant", "timeline"})

func (r *Receiver) feedback() protocol.Feedback {
	return protocol.Feedback{
		LastReceivedLsn:     r.tl.LastRecordLsn(),
		DiskConsistentLsn:   r.tl.DiskConsistentLsn(),
		RemoteConsistentLsn: r.tl.RemoteConsistentLsn(),
	}
}

func (r *Receiver) behind(ctx context.Context, current Safekeeper, commit lsn.Lsn) bool {
	for _, sk := range r.cfg.Safekeepers {
		if sk == current {
			continue
		}
		other, err := r.status.commitLsn(ctx, sk, r.tenant, r.timeline)
		if err == nil && other > commit && uint64(other-commit) > r.cfg.MaxLag {
			return true
		}
	}
	return false
}
