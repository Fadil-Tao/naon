package controlplane

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/iox"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const (
	DefaultBranch      = "main"
	DefaultSegmentSize = 16 << 20
	StartLsn           = lsn.Lsn(0x100)
	StateFileName      = "state.toml"
	maxNameLen         = 30
)

var (
	ErrNoDatabase = errors.New("controlplane: unknown database")
	ErrNoBranch   = errors.New("controlplane: unknown branch")
	ErrBadConfig  = errors.New("controlplane: bad config")
	ErrBadName    = errors.New("controlplane: names are 1-30 lowercase letters, digits or single -, not starting or ending with -")
)

type Service struct {
	Addr string `toml:"addr"`
	HTTP string `toml:"http"`
}

type Branch struct {
	Timeline string `toml:"timeline"`
	Parent   string `toml:"parent,omitempty"`
	Lsn      string `toml:"lsn"`
	Deleting bool   `toml:"deleting,omitempty"`
}

type Database struct {
	Tenant    string            `toml:"tenant"`
	TokenHash string            `toml:"token_hash,omitempty"`
	Deleting  bool              `toml:"deleting,omitempty"`
	Branches  map[string]Branch `toml:"branches"`
}

type Config struct {
	SegmentSize uint64
	Pageserver  Service
	Safekeepers []Service
	AdminToken  string
}

func (c *Config) validate() error {
	if c.Pageserver.Addr == "" || c.Pageserver.HTTP == "" {
		return fmt.Errorf("%w: pageserver needs addr and http", ErrBadConfig)
	}
	if len(c.Safekeepers) == 0 {
		return fmt.Errorf("%w: no safekeepers", ErrBadConfig)
	}
	for i, sk := range c.Safekeepers {
		if sk.Addr == "" || sk.HTTP == "" {
			return fmt.Errorf("%w: safekeepers[%d] needs addr and http", ErrBadConfig, i)
		}
	}
	return nil
}

type state struct {
	Databases map[string]Database `toml:"databases"`
}

func loadState(path string) (*state, error) {
	st := &state{}
	md, err := toml.DecodeFile(path, st)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s: %w", ErrBadConfig, path, err)
	}
	if keys := md.Undecoded(); len(keys) > 0 {
		return nil, fmt.Errorf("%w: %s: unknown keys %v", ErrBadConfig, path, keys)
	}
	if st.Databases == nil {
		st.Databases = map[string]Database{}
	}
	return st, nil
}

func saveState(path string, st *state) error {
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(st); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return iox.WriteFile(path, buf.Bytes())
}

func (s *state) clone() map[string]Database {
	out := make(map[string]Database, len(s.Databases))
	for name, d := range s.Databases {
		out[name] = Database{Tenant: d.Tenant, Deleting: d.Deleting, Branches: maps.Clone(d.Branches)}
	}
	return out
}

func (s *state) resolve(db, branch string) (ids.TenantID, ids.TimelineID, Branch, error) {
	d, ok := s.Databases[db]
	if !ok {
		return ids.TenantID{}, ids.TimelineID{}, Branch{}, fmt.Errorf("%w: %s", ErrNoDatabase, db)
	}
	b, ok := d.Branches[branch]
	if !ok {
		return ids.TenantID{}, ids.TimelineID{}, Branch{}, fmt.Errorf("%w: %s/%s", ErrNoBranch, db, branch)
	}
	tenant, err := ids.ParseTenantID(d.Tenant)
	if err != nil {
		return ids.TenantID{}, ids.TimelineID{}, Branch{}, fmt.Errorf("%w: database %s: %w", ErrBadConfig, db, err)
	}
	tl, err := ids.ParseTimelineID(b.Timeline)
	if err != nil {
		return ids.TenantID{}, ids.TimelineID{}, Branch{}, fmt.Errorf("%w: branch %s/%s: %w", ErrBadConfig, db, branch, err)
	}
	return tenant, tl, b, nil
}

// reservedNames can't name a database: its hostname <name>.<domain> usually
// has a DNS record of its own, which wins over the wildcard.
var reservedNames = map[string]bool{"www": true, "mail": true, "api": true, "admin": true, "app": true,
	"ftp": true, "smtp": true, "imap": true, "ns1": true, "ns2": true, "status": true}

func validDatabaseName(name string) error {
	if reservedNames[name] {
		return fmt.Errorf("%w: %q is reserved, its hostname is usually taken by other DNS records", ErrBadName, name)
	}
	return validName(name)
}

func validName(name string) error {
	bad := len(name) == 0 || len(name) > maxNameLen ||
		strings.HasPrefix(name, "-") || strings.HasSuffix(name, "-") || strings.Contains(name, "--")
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			bad = true
		}
	}
	if bad {
		return fmt.Errorf("%w: %q", ErrBadName, name)
	}
	return nil
}
