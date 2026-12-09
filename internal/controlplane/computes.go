package controlplane

import (
	"errors"
	"maps"
	"sync"
)

var ErrClosed = errors.New("controlplane: computes closed")

type Computes struct {
	cp       *ControlPlane
	mu       sync.Mutex
	sessions map[string]*Session
	closed   bool
}

func NewComputes(cp *ControlPlane) *Computes {
	return &Computes{cp: cp, sessions: map[string]*Session{}}
}

func (c *Computes) Writer(db, branch string) (*Session, error) {
	key := db + "/" + branch
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if s, ok := c.sessions[key]; ok {
		if s.Err() == nil {
			return s, nil
		}
		s.Close()
		delete(c.sessions, key)
	}
	s, err := c.cp.OpenWriter(db, branch)
	if err != nil {
		return nil, err
	}
	c.sessions[key] = s
	return s, nil
}

// snapshot is the open computes, by "db/branch".
func (c *Computes) snapshot() map[string]*Session {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.sessions)
}

func (c *Computes) Drop(db, branch string) {
	key := db + "/" + branch
	c.mu.Lock()
	s, ok := c.sessions[key]
	delete(c.sessions, key)
	c.mu.Unlock()
	if ok {
		s.Close()
	}
}

func (c *Computes) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var errs []error
	for key, s := range c.sessions {
		errs = append(errs, s.Close())
		delete(c.sessions, key)
	}
	return errors.Join(errs...)
}
