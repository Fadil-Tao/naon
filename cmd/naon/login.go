package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"golang.org/x/term"

	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
)

type savedLogin struct {
	Host  string `toml:"host"`
	Token string `toml:"token"`
}

func loginPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "naon", "login.toml"), nil
}

func loadLogin() (savedLogin, error) {
	var l savedLogin
	p, err := loginPath()
	if err != nil {
		return l, nil
	}
	if _, err := toml.DecodeFile(p, &l); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return savedLogin{}, fmt.Errorf("%s: %w", p, err)
	}
	return l, nil
}

func saveLogin(l savedLogin) error {
	p, err := loginPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(p), ".login-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := toml.NewEncoder(f).Encode(l); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), p)
}

// tokenFor returns the saved token only when target is the saved host or a
// database subdomain of it, so the token never goes to another server.
func (l savedLogin) tokenFor(target string) string {
	if l.Token == "" {
		return ""
	}
	s, err1 := url.Parse(l.Host)
	t, err2 := url.Parse(target)
	if err1 != nil || err2 != nil || s.Scheme != t.Scheme || s.Port() != t.Port() {
		return ""
	}
	if t.Hostname() == s.Hostname() || strings.HasSuffix(t.Hostname(), "."+s.Hostname()) {
		return l.Token
	}
	return ""
}

func cmdLogin(ctx context.Context, host, token string, args []string, in io.Reader, out io.Writer) error {
	switch len(args) {
	case 0:
	case 1:
		host = strings.TrimSuffix(args[0], "/")
	default:
		return errUsage
	}
	if u, err := url.Parse(host); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: login wants a URL like http://localhost:8080, got %q", errUsage, host)
	}
	if token == "" {
		fmt.Fprintf(out, "admin token for %s: ", host)
		var err error
		if token, err = readSecret(in, out); err != nil {
			return err
		}
	}
	if token == "" {
		return errors.New("no token given")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := httpapi.NewClient(host, token).Databases(ctx); err != nil {
		return fmt.Errorf("login to %s: %w", host, err)
	}
	if err := saveLogin(savedLogin{Host: host, Token: token}); err != nil {
		return err
	}
	fmt.Fprintf(out, "logged in to %s\n", host)
	return nil
}

func readSecret(in io.Reader, out io.Writer) (string, error) {
	if f, ok := in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		b, err := term.ReadPassword(int(f.Fd()))
		fmt.Fprintln(out)
		return strings.TrimSpace(string(b)), err
	}
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

func cmdLogout(args []string, out io.Writer) error {
	if len(args) != 0 {
		return errUsage
	}
	p, err := loginPath()
	if err != nil {
		return err
	}
	switch err := os.Remove(p); {
	case errors.Is(err, fs.ErrNotExist):
		fmt.Fprintln(out, "not logged in")
	case err != nil:
		return err
	default:
		fmt.Fprintln(out, "logged out")
	}
	return nil
}
