package runnerd_test

// The runner daemon at a real jobs-server, on loopback: it dials the two
// runner ALPNs (jobs-runner-nats/5.0, jobs-runner-amber/2.0) with NO kept
// key and no introduction, and joins the fleet. The boot self-test is
// skipped (it needs a working sandbox); nothing is built here.

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jobs-build/jobs-iroh/amber"
	"github.com/jobs-build/jobs-iroh/introduction"
	"github.com/jobs-build/jobs-iroh/introduction/introtest"
	"github.com/jobs-build/jobs-iroh/runnerd"
	"github.com/jobs-build/jobs-iroh/serve"
)

func TestRunnerJoinsServerWithoutAKey(t *testing.T) {
	// The daemon points TMPDIR at its work directory, for the whole
	// process: put it back when this test ends (Setenv restores it), or
	// every later t.TempDir lands in a directory that is gone.
	t.Setenv("TMPDIR", os.Getenv("TMPDIR"))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	logger, log := introtest.NewLog()
	ready := make(chan *serve.Server, 1)
	srvDone := make(chan error, 1)
	srvCtx, stopSrv := context.WithCancel(ctx)
	go func() {
		srvDone <- serve.Run(srvCtx, serve.Options{
			DataDir:       t.TempDir(),
			BindAddr:      netip.AddrPortFrom(netip.IPv6Loopback(), 0),
			DataEndpoints: 1,
			Logger:        logger,
			Ready:         func(s *serve.Server) { ready <- s },
		})
	}()
	var srv *serve.Server
	select {
	case srv = <-ready:
	case err := <-srvDone:
		t.Fatalf("server: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("server not ready")
	}

	dataDir := t.TempDir()
	runDone := make(chan error, 1)
	runCtx, stopRunner := context.WithCancel(ctx)
	go func() {
		runDone <- runnerd.Run(runCtx, runnerd.Options{
			ServerID:     srv.Endpoint.ID().String(),
			Addrs:        []string{srv.Endpoint.LocalAddr().String()},
			DataDir:      dataDir,
			Name:         "test-runner",
			Platform:     "linux/amd64",
			CPU:          "1",
			Memory:       "1Gi",
			SkipSelfTest: true,
			BindAddr:     netip.AddrPortFrom(netip.IPv6Loopback(), 0),
		})
	}()
	t.Cleanup(func() {
		stopRunner()
		select {
		case <-runDone:
		case <-time.After(30 * time.Second):
			t.Error("runner did not shut down")
		}
		stopSrv()
		select {
		case <-srvDone:
		case <-time.After(30 * time.Second):
			t.Error("server did not shut down")
		}
	})

	// The runner says hello over the NATS tunnel and shows in the fleet.
	deadline := time.Now().Add(60 * time.Second)
	for {
		if fleet := srv.Sched.Fleet(); len(fleet) == 1 && fleet[0].Name == "test-runner" {
			break
		}
		select {
		case err := <-runDone:
			t.Fatalf("the runner ended: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the runner never joined the fleet: %+v", srv.Sched.Fleet())
		}
		time.Sleep(100 * time.Millisecond)
	}

	// It came on the runner's ALPNs, and introduced nothing: no kept key
	// is in its data directory, the server named none in its log and
	// refused nobody.
	if conns := log.Records(map[string]string{"msg": "connected", "service": "runner-nats"}); len(conns) == 0 {
		t.Fatal("no connection on the runner's NATS ALPN")
	} else if _, named := conns[0]["client"]; named {
		t.Fatalf("a runner connection carries a kept key: %v", conns[0])
	}
	if _, err := os.Stat(filepath.Join(dataDir, introduction.KeyFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the runner made a client key: %v", err)
	}
	for _, svc := range []string{"build", "admin", "amber-admin", "amber-admin-data"} {
		if conns := log.Records(map[string]string{"msg": "connected", "service": svc}); len(conns) != 0 {
			t.Fatalf("the runner connected on %s: %v", svc, conns)
		}
	}
	if refused := log.Records(map[string]string{"msg": "connection refused"}); len(refused) != 0 {
		t.Fatalf("the server refused the runner: %v", refused)
	}
}

// A runner's data directory of 0.36 is refused with the line that names
// what to remove, and is left as it was.
func TestRunnerRefusesOldData(t *testing.T) {
	dataDir := t.TempDir()
	for _, p := range []string{"runner-id", "store/refs/MANIFEST-000001", "store/packstore/x", "cache/trees/abc/f", "refaccess.cbor"} {
		full := filepath.Join(dataDir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	list := func() string {
		var out []string
		_ = filepath.Walk(dataDir, func(p string, _ os.FileInfo, _ error) error { out = append(out, p); return nil })
		sort.Strings(out)
		return strings.Join(out, "\n")
	}
	before := list()
	err := runnerd.Run(t.Context(), runnerd.Options{
		ServerID:     strings.Repeat("ab", 32),
		Addrs:        []string{"[::1]:1"},
		DataDir:      dataDir,
		SkipSelfTest: true,
	})
	if !errors.Is(err, amber.ErrOldStore) {
		t.Fatalf("Run = %v, want amber.ErrOldStore", err)
	}
	for _, want := range []string{dataDir, "jobs-runner", "store/", "cache/", "refaccess.cbor"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the line does not name %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "runner-id") {
		t.Errorf("the line tells the operator to remove runner-id: %v", err)
	}
	if after := list(); after != before {
		t.Fatalf("a refused start changed the data directory:\n%s", after)
	}
}
