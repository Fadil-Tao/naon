package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const usage = `usage: naon [-config path] <command>

  init -pageserver addr=http -safekeeper addr=http [-safekeeper ...] [-segment-size n]
  db create <name>
  db branch <name> <branch> [-from main] [-at lsn]
  db shell <name> [-branch main] [-at lsn]
  db list
  db show <name>

Without a config file, db commands create one from NAON_PAGESERVER (addr=http)
and NAON_SAFEKEEPERS (comma-separated addr=http) when those are set.
`

var errUsage = errors.New("bad usage")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:], os.Stdin, os.Stdout)
	if errors.Is(err, errUsage) {
		fmt.Fprint(os.Stderr, usage)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "naon:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	global := flag.NewFlagSet("naon", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	config := global.String("config", envOr("NAON_CONFIG", ".naon/config.toml"), "config file")
	if err := global.Parse(args); err != nil {
		return fmt.Errorf("%w: %w", errUsage, err)
	}
	rest := global.Args()
	switch {
	case len(rest) >= 1 && rest[0] == "init":
		return cmdInit(*config, rest[1:], out)
	case len(rest) >= 2 && rest[0] == "db":
		cp, err := load(*config)
		if err != nil {
			return err
		}
		switch rest[1] {
		case "create":
			return cmdCreate(ctx, cp, rest[2:], out)
		case "branch":
			return cmdBranch(ctx, cp, rest[2:], out)
		case "shell":
			return cmdShell(cp, rest[2:], in, out)
		case "list":
			return cmdList(cp, rest[2:], out)
		case "show":
			return cmdShow(ctx, cp, rest[2:], out)
		}
	}
	return errUsage
}

func load(path string) (*controlplane.ControlPlane, error) {
	cp, err := controlplane.Load(path)
	if !errors.Is(err, controlplane.ErrNoConfig) || os.Getenv("NAON_PAGESERVER") == "" {
		return cp, err
	}
	cfg, err := configFromEnv()
	if err != nil {
		return nil, err
	}
	if err := controlplane.Init(path, cfg); err != nil {
		return nil, err
	}
	return controlplane.Load(path)
}

func configFromEnv() (controlplane.Config, error) {
	var cfg controlplane.Config
	ps, err := parseService(os.Getenv("NAON_PAGESERVER"))
	if err != nil {
		return cfg, fmt.Errorf("NAON_PAGESERVER: %w", err)
	}
	cfg.Pageserver = ps
	for _, v := range strings.Split(os.Getenv("NAON_SAFEKEEPERS"), ",") {
		if v = strings.TrimSpace(v); v == "" {
			continue
		}
		sk, err := parseService(v)
		if err != nil {
			return cfg, fmt.Errorf("NAON_SAFEKEEPERS: %w", err)
		}
		cfg.Safekeepers = append(cfg.Safekeepers, sk)
	}
	return cfg, nil
}

func cmdInit(path string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var cfg controlplane.Config
	fs.Func("pageserver", "addr=http", func(v string) error {
		s, err := parseService(v)
		cfg.Pageserver = s
		return err
	})
	fs.Func("safekeeper", "addr=http (repeat)", func(v string) error {
		s, err := parseService(v)
		cfg.Safekeepers = append(cfg.Safekeepers, s)
		return err
	})
	fs.Uint64Var(&cfg.SegmentSize, "segment-size", controlplane.DefaultSegmentSize, "safekeeper WAL segment size")
	if _, err := positional(fs, args, 0); err != nil {
		return err
	}
	if err := controlplane.Init(path, cfg); err != nil {
		return err
	}
	fmt.Fprintf(out, "wrote %s: pageserver %s, %d safekeepers\n", path, cfg.Pageserver.Addr, len(cfg.Safekeepers))
	return nil
}

func cmdCreate(ctx context.Context, cp *controlplane.ControlPlane, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("create", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	d, err := cp.CreateDatabase(ctx, pos[0])
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "created %s (tenant %s), branch %s at %s\n", pos[0], d.Tenant, controlplane.DefaultBranch, d.Branches[controlplane.DefaultBranch].Lsn)
	return nil
}

func cmdBranch(ctx context.Context, cp *controlplane.ControlPlane, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("branch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	from := fs.String("from", controlplane.DefaultBranch, "parent branch")
	at := fs.String("at", "", "branch point LSN, default: parent's latest")
	pos, err := positional(fs, args, 2)
	if err != nil {
		return err
	}
	point, err := optionalLsn(*at)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	b, err := cp.Branch(ctx, pos[0], pos[1], *from, point)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "created branch %s from %s at %s\n", pos[1], *from, b.Lsn)
	return nil
}

func cmdShell(cp *controlplane.ControlPlane, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("shell", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", controlplane.DefaultBranch, "branch")
	at := fs.String("at", "", "read-only at this LSN")
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	point, err := optionalLsn(*at)
	if err != nil {
		return err
	}
	var s *controlplane.Session
	if point != 0 {
		s, err = cp.OpenReader(pos[0], *branch, point)
	} else {
		s, err = cp.OpenWriter(pos[0], *branch)
	}
	if err != nil {
		return err
	}
	defer s.Close()
	interactive := isTerminal(in)
	if interactive {
		mode := "read-write"
		if s.ReadOnly {
			mode = "read-only"
		}
		fmt.Fprintf(out, "%s/%s %s at %s, end statements with ; (.help for commands)\n", pos[0], *branch, mode, s.Lsn())
	}
	return shell(in, out, s.DB, s.Lsn, interactive)
}

func cmdList(cp *controlplane.ControlPlane, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if _, err := positional(fs, args, 0); err != nil {
		return err
	}
	cfg := cp.Config()
	for _, name := range cfg.DatabaseNames() {
		var branches []string
		for b := range cfg.Databases[name].Branches {
			branches = append(branches, b)
		}
		fmt.Fprintf(out, "%s\t%s\n", name, strings.Join(sorted(branches), ", "))
	}
	return nil
}

func cmdShow(ctx context.Context, cp *controlplane.ControlPlane, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("show", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pos, err := positional(fs, args, 1)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	sts, err := cp.Status(ctx, pos[0])
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "BRANCH\tPARENT\tFROM\tLAST RECORD\tON DISK\tIN S3\tCOMMITTED\tSAFEKEEPERS")
	for _, st := range sts {
		parent := st.Parent
		if parent == "" {
			parent = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d/%d\n", st.Name, parent, st.BranchLsn,
			dash(st.LastRecordLsn), dash(st.DiskConsistentLsn), dash(st.RemoteConsistentLsn), dash(st.CommitLsn),
			st.SafekeepersUp, len(cp.Config().Safekeepers))
	}
	return tw.Flush()
}

func positional(fs *flag.FlagSet, args []string, n int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, fmt.Errorf("%w: %w", errUsage, err)
		}
		args = fs.Args()
		if len(args) == 0 {
			break
		}
		pos, args = append(pos, args[0]), args[1:]
	}
	if len(pos) != n {
		return nil, fmt.Errorf("%w: %s wants %d arguments, got %d", errUsage, fs.Name(), n, len(pos))
	}
	return pos, nil
}

func parseService(v string) (controlplane.Service, error) {
	addr, httpURL, ok := strings.Cut(v, "=")
	if !ok || addr == "" || httpURL == "" {
		return controlplane.Service{}, fmt.Errorf("want addr=http, got %q", v)
	}
	return controlplane.Service{Addr: addr, HTTP: strings.TrimSuffix(httpURL, "/")}, nil
}

func optionalLsn(s string) (lsn.Lsn, error) {
	if s == "" {
		return 0, nil
	}
	l, err := lsn.Parse(s)
	if err != nil {
		return 0, fmt.Errorf("%w: -at: %w", errUsage, err)
	}
	return l, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func isTerminal(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
