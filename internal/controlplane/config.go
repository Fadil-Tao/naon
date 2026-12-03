package controlplane

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/BurntSushi/toml"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const (
	DefaultBranch      = "main"
	DefaultSegmentSize = 16 << 20
	StartLsn           = lsn.Lsn(0x100)
)

var (
	ErrNoConfig     = errors.New("controlplane: no config, run naon init first")
	ErrConfigExists = errors.New("controlplane: config already exists")
	ErrNoDatabase   = errors.New("controlplane: unknown database")
	ErrNoBranch     = errors.New("controlplane: unknown branch")
	ErrBadConfig    = errors.New("controlplane: bad config")
)

type Service struct {
	Addr string `toml:"addr"`
	HTTP string `toml:"http"`
}

type Branch struct {
	Timeline string `toml:"timeline"`
	Parent   string `toml:"parent,omitempty"`
	Lsn      string `toml:"lsn"`
}

type Database struct {
	Tenant   string            `toml:"tenant"`
	Branches map[string]Branch `toml:"branches"`
}

type Config struct {
	SegmentSize uint64              `toml:"segment_size"`
	Pageserver  Service             `toml:"pageserver"`
	Safekeepers []Service           `toml:"safekeepers"`
	Databases   map[string]Database `toml:"databases"`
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

func Init(path string, cfg Config) error {
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%w: %s", ErrConfigExists, path)
	}
	if cfg.SegmentSize == 0 {
		cfg.SegmentSize = DefaultSegmentSize
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	return save(path, &cfg)
}

func load(path string) (*Config, error) {
	var cfg Config
	md, err := toml.DecodeFile(path, &cfg)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrNoConfig, path)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBadConfig, path, err)
	}
	if keys := md.Undecoded(); len(keys) > 0 {
		return nil, fmt.Errorf("%w: %s: unknown keys %v", ErrBadConfig, path, keys)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Databases == nil {
		cfg.Databases = map[string]Database{}
	}
	return &cfg, nil
}

func save(path string, cfg *Config) error {
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(cfg); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (c Config) DatabaseNames() []string {
	return slices.Sorted(maps.Keys(c.Databases))
}

func (c *Config) resolve(db, branch string) (ids.TenantID, ids.TimelineID, Branch, error) {
	d, ok := c.Databases[db]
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
