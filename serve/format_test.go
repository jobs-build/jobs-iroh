package serve

import (
	"context"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jobs-build/jobs-iroh/amber"
)

// listing is every path under dir with its size: what a refused start must
// leave exactly as it was.
func listing(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		size := info.Size()
		if d.IsDir() {
			size = 0
		}
		out = append(out, rel+" "+info.Mode().String()+" "+time.Duration(size).String())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// runRefused starts a server on dir and expects it to refuse at once.
func runRefused(t *testing.T, dir string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := Run(ctx, Options{
		DataDir:  dir,
		BindAddr: netip.AddrPortFrom(netip.IPv6Loopback(), 0),
		Ready:    func(*Server) { cancel(); t.Error("the server started") },
	})
	if err == nil {
		t.Fatal("the server ran on this data directory")
	}
	return err
}

// A data directory of 0.36 — or anything of one — is refused with one line
// that names what to remove, and nothing in it is touched.
func TestOldDataRefused(t *testing.T) {
	put := func(t *testing.T, dir, rel string) {
		t.Helper()
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cases := map[string]func(t *testing.T, dir string){
		// The whole of a 0.36 data directory (the store's sign is
		// Pebble's MANIFEST in refs/, amber.IsOldStore).
		"a 0.36 data directory": func(t *testing.T, dir string) {
			put(t, dir, "server.key")
			put(t, dir, "store/refs/MANIFEST-000001")
			put(t, dir, "store/packstore/seg-0001")
			put(t, dir, "nats/jetstream/x")
			put(t, dir, "refaccess.cbor")
		},
		// An operator who removed only store/: a new store must not run
		// on the old queue and the old pins.
		"nats and refaccess left behind": func(t *testing.T, dir string) {
			put(t, dir, "server.key")
			put(t, dir, "nats/jetstream/x")
			put(t, dir, "refaccess.cbor")
		},
		"only nats left":           func(t *testing.T, dir string) { put(t, dir, "nats/jetstream/x") },
		"only refaccess.cbor left": func(t *testing.T, dir string) { put(t, dir, "refaccess.cbor") },
		"an unmarked store":        func(t *testing.T, dir string) { put(t, dir, "store/packstore/x") },
		// A 0.36 store under a marker (somebody copied one in): the
		// store's own sign still refuses it.
		"an old store under a marker": func(t *testing.T, dir string) {
			put(t, dir, "store/refs/MANIFEST-000001")
			if err := os.WriteFile(filepath.Join(dir, formatFile), []byte(dataFormat+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
		// A store somebody already opened with the new core: its refs
		// were migrated, old keys and all.
		"a migrated store under a marker": func(t *testing.T, dir string) {
			put(t, dir, "store/refs/pebble-migrated/MANIFEST-000001")
			put(t, dir, "store/refs/refs.sqlite")
			if err := os.WriteFile(filepath.Join(dir, formatFile), []byte(dataFormat+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, prepare := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			prepare(t, dir)
			before := listing(t, dir)
			err := runRefused(t, dir)
			if !errors.Is(err, amber.ErrOldStore) {
				t.Fatalf("refused with %v, want amber.ErrOldStore", err)
			}
			line := err.Error()
			if strings.Contains(line, "\n") {
				t.Fatalf("the refusal is more than one line: %q", line)
			}
			for _, want := range []string{dir, "jobs-server", "0.36", "store/", "nats/", "refaccess.cbor"} {
				if !strings.Contains(line, want) {
					t.Errorf("the line does not name %q: %s", want, line)
				}
			}
			if strings.Contains(line, "server.key") {
				t.Errorf("the line tells the operator to remove server.key: %s", line)
			}
			if after := listing(t, dir); strings.Join(after, "\n") != strings.Join(before, "\n") {
				t.Fatalf("a refused start changed the data directory:\nbefore %v\nafter  %v", before, after)
			}
		})
	}
}

// server.key alone is a first start: the key (so the endpoint ID) is kept
// over the move from 0.36, and the server marks the directory as its own.
func TestFirstStartWritesFormat(t *testing.T) {
	for _, withKey := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		dir := t.TempDir()
		wantID := ""
		if withKey {
			sk, err := loadOrCreateSecretKey(filepath.Join(dir, "server.key"))
			if err != nil {
				t.Fatal(err)
			}
			wantID = sk.Public().String()
		}
		srv := startServerOpts(t, ctx, Options{DataDir: dir})
		if withKey && srv.Endpoint.ID().String() != wantID {
			t.Fatalf("endpoint ID %s, want the kept key's %s", srv.Endpoint.ID(), wantID)
		}
		b, err := os.ReadFile(filepath.Join(dir, formatFile))
		if err != nil || string(b) != dataFormat+"\n" {
			t.Fatalf("format marker = %q, %v; want %q", b, err, dataFormat+"\n")
		}
		cancel()
	}
}

// A second start on the server's own data — store, nats and refaccess.cbor
// all there, under the marker — is no refusal.
func TestRestartOnOwnData(t *testing.T) {
	dir := t.TempDir()
	for i := range 2 {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		ready := make(chan *Server, 1)
		go func() {
			done <- Run(ctx, Options{
				DataDir:     dir,
				BindAddr:    netip.AddrPortFrom(netip.IPv6Loopback(), 0),
				GCRetention: time.Hour,
				Ready:       func(s *Server) { ready <- s },
			})
		}()
		select {
		case <-ready:
		case err := <-done:
			t.Fatalf("start %d: %v", i+1, err)
		case <-time.After(30 * time.Second):
			t.Fatalf("start %d: not ready", i+1)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
	}
	for _, p := range []string{"store", "nats", "refaccess.cbor", formatFile} {
		if _, err := os.Stat(filepath.Join(dir, p)); err != nil {
			t.Errorf("after two runs: %v", err)
		}
	}
}

// A marker of another format is another release's data: refused, with a
// line of its own, and not treated as 0.36.
func TestUnknownFormatRefused(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, formatFile), []byte("3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	before := listing(t, dir)
	err := runRefused(t, dir)
	if errors.Is(err, amber.ErrOldStore) || !strings.Contains(err.Error(), `format "3"`) {
		t.Fatalf("refused with %v, want the line about data format 3", err)
	}
	if after := listing(t, dir); strings.Join(after, "\n") != strings.Join(before, "\n") {
		t.Fatalf("a refused start changed the data directory: %v", after)
	}
}
