package controlplane

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
)

const (
	tokenPrefix = "naon_"
	DevToken    = "naon-dev"
)

func newToken() (token, hash string) {
	b := make([]byte, 32)
	rand.Read(b)
	token = tokenPrefix + hex.EncodeToString(b)
	return token, hashToken(token)
}

func hashToken(t string) string {
	h := sha256.Sum256([]byte(t))
	return hex.EncodeToString(h[:])
}

func sameHash(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func Bearer(r *http.Request) string {
	v, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(v)
}

func (c *ControlPlane) AuthEnabled() bool { return c.cfg.AdminToken != "" }

func (c *ControlPlane) IsAdmin(token string) bool {
	if !c.AuthEnabled() {
		return true
	}
	return token != "" && sameHash(hashToken(token), c.adminHash)
}

func (c *ControlPlane) CanQuery(db, token string) bool {
	if c.IsAdmin(token) {
		return true
	}
	c.mu.Lock()
	want := c.state.Databases[db].TokenHash
	c.mu.Unlock()
	return token != "" && want != "" && sameHash(hashToken(token), want)
}

func (c *ControlPlane) RotateToken(db string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.state.Databases[db]
	if !ok {
		return "", fmt.Errorf("%w: %s", ErrNoDatabase, db)
	}
	if d.Deleting {
		return "", fmt.Errorf("%w: %s", ErrDropping, db)
	}
	token, hash := newToken()
	d.TokenHash = hash
	c.state.Databases[db] = d
	if err := c.save(); err != nil {
		return "", err
	}
	return token, nil
}
