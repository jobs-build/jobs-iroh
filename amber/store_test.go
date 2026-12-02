package amber_test

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/amber-store/core/refstore"
	"golang.org/x/sys/unix"

	"github.com/jobs-build/jobs-iroh/amber"
)

// TestFileKeyPin pins one key of the key family jobs-iroh 0.37 is on
// (amber-store/core ≥ 0.9.0, where a key is the truncated hash first and the
// header byte last): 3 MiB of a fixed pseudo-random stream, so the pin also
// covers the byte chunker's parameters and the file-index shape. A change of
// this key is a change of EVERY content key — and of what every peer of the
// client protocol (jobs-server, a gateway) has to compute for the same bytes.
func TestFileKeyPin(t *testing.T) {
	data := make([]byte, 3<<20)
	if _, err := rand.New(rand.NewSource(42)).Read(data); err != nil {
		t.Fatal(err)
	}
	k, err := amber.FileKey(data)
	if err != nil {
		t.Fatalf("FileKey: %v", err)
	}
	const want = "53503fd37684c707084cc91820248fdfcc09565c5dcb880d3218e44700003012"
	if got := k.String(); got != want {
		t.Fatalf("FileKey of 3 MiB of rand.NewSource(42) = %s, want %s", got, want)
	}
}

// dirSize sums the sizes of the regular files under dir.
func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			info, err := d.Info()
			if err != nil {
				return err
			}
			n += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return n
}

// TestStoreCompresses: core compresses a packstore only when asked, and Open
// asks (zstd). A compressible ingest lands on disk well below its payload —
// and reads back byte for byte, under the key of the uncompressed bytes.
func TestStoreCompresses(t *testing.T) {
	dir := t.TempDir()
	s, err := amber.Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer s.Close()
	ctx := t.Context()

	// Compressible but not repetitive at chunk scale (identical chunks would
	// dedup and prove nothing about compression): numbered lines.
	var sb strings.Builder
	for i := 0; sb.Len() < 2<<20; i++ {
		fmt.Fprintf(&sb, "line %08d of a compressible payload\n", i)
	}
	data := []byte(sb.String())

	k, err := s.IngestFile(ctx, data)
	if err != nil {
		t.Fatalf("IngestFile: %v", err)
	}
	if fk, err := amber.FileKey(data); err != nil || fk != k {
		t.Fatalf("stored key %s != FileKey %s (%v): compression must change no key", k, fk, err)
	}
	onDisk := dirSize(t, filepath.Join(dir, "packstore"))
	if onDisk == 0 || onDisk > int64(len(data))/2 {
		t.Errorf("packstore holds %d bytes for a %d-byte compressible payload: not compressed", onDisk, len(data))
	}

	r, err := s.File(ctx, k)
	if err != nil {
		t.Fatalf("File: %v", err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if string(got) != string(data) {
		t.Errorf("read back %d bytes, differing from the %d ingested", len(got), len(data))
	}
}

// TestStoreLock: a store is one process's. core 0.12.0's packstore takes
// only a shared flock, so the exclusion is the store's own <dir>/lock: a
// second Open of an open store fails with an error wrapping EWOULDBLOCK
// (callers match on that), and succeeds once the first is closed.
func TestStoreLock(t *testing.T) {
	dir := t.TempDir()
	first, err := amber.Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	second, err := amber.Open(dir)
	if err == nil {
		second.Close()
		first.Close()
		t.Fatal("second Open of an open store succeeded")
	}
	if !errors.Is(err, unix.EWOULDBLOCK) {
		t.Errorf("second Open error %q does not wrap EWOULDBLOCK", err)
	}
	if !strings.Contains(err.Error(), "held open by another process") {
		t.Errorf("second Open error %q does not say the store is held", err)
	}
	if errors.Is(err, amber.ErrOldStore) {
		t.Errorf("a held store was reported as an old one: %v", err)
	}

	// The failed attempt must not have disturbed the holder.
	k, err := first.IngestFile(t.Context(), []byte("still the owner"))
	if err != nil {
		t.Fatalf("ingest in the holder after a refused Open: %v", err)
	}
	if err := first.PutRef(t.Context(), "lock-test", k); err != nil {
		t.Fatalf("PutRef in the holder: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	third, err := amber.Open(dir)
	if err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
	defer third.Close()
	if got, ok, err := third.GetKey(t.Context(), "lock-test"); err != nil || !ok || got != k {
		t.Errorf("reopened store: lock-test = %s, %v, %v; want %s", got, ok, err, k)
	}
}

// extractFixture unpacks testdata/<name>.tar.gz (one top-level directory
// <name>/) into a temp dir and returns the extracted directory.
func extractFixture(t *testing.T, name string) string {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name+".tar.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("fixture %s: %v", name, err)
		}
		if !filepath.IsLocal(h.Name) {
			t.Fatalf("fixture %s: entry %q escapes", name, h.Name)
		}
		p := filepath.Join(dest, h.Name)
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, data, 0o644); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("fixture %s: entry %q of unexpected type %c", name, h.Name, h.Typeflag)
		}
	}
	return filepath.Join(dest, name)
}

// listing is every path under dir with its type, size and mtime — what a
// refused Open must leave exactly as it was.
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
			size = 0 // a directory's size is the filesystem's business
		}
		out = append(out, fmt.Sprintf("%s %v %d %d", rel, info.Mode(), size, info.ModTime().UnixNano()))
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	slices.Sort(out)
	return out
}

// requireRefused asserts that dir is refused as an old store and that the
// attempt created and changed nothing in it — the lock file included.
func requireRefused(t *testing.T, dir string) {
	t.Helper()
	before := listing(t, dir)
	if !amber.IsOldStore(dir) {
		t.Errorf("IsOldStore(%s) = false", dir)
	}
	s, err := amber.Open(dir)
	if err == nil {
		s.Close()
		t.Fatal("Open of a 0.36 store succeeded")
	}
	if !errors.Is(err, amber.ErrOldStore) {
		t.Fatalf("Open error %q does not wrap ErrOldStore", err)
	}
	if errors.Is(err, unix.EWOULDBLOCK) {
		t.Errorf("an old store was reported as a held one: %v", err)
	}
	if after := listing(t, dir); !slices.Equal(before, after) {
		t.Errorf("the refused Open changed the directory:\nbefore:\n  %s\nafter:\n  %s",
			strings.Join(before, "\n  "), strings.Join(after, "\n  "))
	}
	if _, err := os.Lstat(filepath.Join(dir, "lock")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the refused Open left a lock file (stat: %v)", err)
	}
}

// TestOldStoreRefused: a store written by jobs-iroh v0.36.0 (fixtures under
// testdata, written by that release's amber.Open — see the comment in
// oldstore.go for the sign) is refused with ErrOldStore before anything in
// the directory is touched. "empty" is a store that was only ever opened and
// closed: every 0.36 store has Pebble's MANIFEST from its first open. "used"
// holds one file and one reference, so also a segment of format 1.
func TestOldStoreRefused(t *testing.T) {
	for _, name := range []string{"store-v0.36.0-empty", "store-v0.36.0-used"} {
		t.Run(name, func(t *testing.T) {
			dir := extractFixture(t, name)
			if ents, _ := filepath.Glob(filepath.Join(dir, "refs", "MANIFEST-*")); len(ents) == 0 {
				t.Fatalf("fixture %s has no refs/MANIFEST-* — not a 0.36 store?", name)
			}
			requireRefused(t, dir)
		})
	}

	// An old refs/ beside a removed packstore/ — the half-cleaned data
	// directory — is refused the same way.
	t.Run("refs without packstore", func(t *testing.T) {
		dir := extractFixture(t, "store-v0.36.0-used")
		if err := os.RemoveAll(filepath.Join(dir, "packstore")); err != nil {
			t.Fatal(err)
		}
		requireRefused(t, dir)
	})

	// What core 0.12.0 does to an old refs/ when nothing stops it: it
	// imports the Pebble store into SQLite — old keys and all — without a
	// word and moves Pebble's files to refs/pebble-migrated/. A directory
	// that went through that is refused by that leftover.
	t.Run("migrated by the new core", func(t *testing.T) {
		dir := extractFixture(t, "store-v0.36.0-used")
		rs, err := refstore.Open(filepath.Join(dir, "refs"), true)
		if err != nil {
			t.Fatalf("core's refstore.Open of a 0.36 refs/: %v", err)
		}
		recs, err := rs.All()
		if err != nil {
			t.Fatalf("All: %v", err)
		}
		if err := rs.Close(); err != nil {
			t.Fatal(err)
		}
		if len(recs) != 1 || recs[0].Name != "fixture:v0.36.0" {
			t.Errorf("migrated references = %v, want the fixture's one", recs)
		}
		if ents, _ := filepath.Glob(filepath.Join(dir, "refs", "MANIFEST-*")); len(ents) != 0 {
			t.Errorf("after core's migration refs/ still holds %v", ents)
		}
		if _, err := os.Stat(filepath.Join(dir, "refs", "pebble-migrated")); err != nil {
			t.Fatalf("core's migration left no refs/pebble-migrated: %v", err)
		}
		requireRefused(t, dir)
	})

	// The leftover alone is the sign too.
	t.Run("pebble-migrated in a new store", func(t *testing.T) {
		dir := t.TempDir()
		s, err := amber.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, "refs", "pebble-migrated"), 0o755); err != nil {
			t.Fatal(err)
		}
		// The lock file of the earlier Open is there already; only the
		// "nothing changed" half of requireRefused applies.
		before := listing(t, dir)
		if _, err := amber.Open(dir); !errors.Is(err, amber.ErrOldStore) {
			t.Fatalf("Open error %v does not wrap ErrOldStore", err)
		}
		if after := listing(t, dir); !slices.Equal(before, after) {
			t.Errorf("the refused Open changed the directory")
		}
	})
}

// TestNewStoreReopens: a store of this release never carries the sign — a
// fresh one, an empty one and a used one all reopen, with their content.
func TestNewStoreReopens(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store") // Open creates it
	if amber.IsOldStore(dir) {
		t.Fatal("a missing directory is reported as an old store")
	}
	s, err := amber.Open(dir)
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if amber.IsOldStore(dir) {
		t.Fatal("an empty store of this release is reported as an old one")
	}

	s, err = amber.Open(dir)
	if err != nil {
		t.Fatalf("reopen of an empty store: %v", err)
	}
	k, err := s.IngestFile(t.Context(), []byte("a file of this release"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PutRef(t.Context(), "reopen-test", k); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if amber.IsOldStore(dir) {
		t.Fatal("a used store of this release is reported as an old one")
	}
	if _, err := os.Stat(filepath.Join(dir, "refs", "refs.sqlite")); err != nil {
		t.Errorf("a store of this release keeps its references in refs/refs.sqlite: %v", err)
	}

	s, err = amber.Open(dir)
	if err != nil {
		t.Fatalf("reopen of a used store: %v", err)
	}
	defer s.Close()
	if got, ok, err := s.GetKey(t.Context(), "reopen-test"); err != nil || !ok || got != k {
		t.Errorf("reopened store: reopen-test = %s, %v, %v; want %s", got, ok, err, k)
	}
	if has, err := s.Has(k); err != nil || !has {
		t.Errorf("reopened store: Has(%s) = %v, %v", k, has, err)
	}
}

// TestOldDataError: the operator's line names the directory, the program
// and what to remove, on one line, and still is ErrOldStore.
func TestOldDataError(t *testing.T) {
	err := amber.OldDataError("jobs-server", "/var/lib/jobs", "store/", "nats/", "refaccess.cbor")
	if !errors.Is(err, amber.ErrOldStore) {
		t.Errorf("OldDataError does not wrap ErrOldStore")
	}
	const want = "/var/lib/jobs holds data of jobs-iroh 0.36 or before, which this release cannot read " +
		"(other keys and an older store format; there is no conversion): " +
		"stop jobs-server, remove store/, nats/, refaccess.cbor from it and start again — everything is built once more"
	if got := err.Error(); got != want {
		t.Errorf("OldDataError text:\n got: %s\nwant: %s", got, want)
	}
	if strings.Contains(err.Error(), "\n") {
		t.Errorf("OldDataError is more than one line")
	}
	// A binary wraps Open's error the same way.
	wrapped := fmt.Errorf("open store: %w", err)
	if !errors.Is(wrapped, amber.ErrOldStore) {
		t.Errorf("a wrapped OldDataError lost ErrOldStore")
	}
}
