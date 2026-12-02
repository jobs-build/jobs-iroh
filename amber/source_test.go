package amber_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/amber-store/core/fstree"
	"github.com/amber-store/core/key"

	"github.com/jobs-build/jobs-iroh/amber"
)

// checkout writes one "checkout" of a small source tree: files, a nested
// directory, an executable, a symlink, an .amberignore with an ignored file,
// and a .git with the given HEAD (a checkout's own business, never source).
func checkout(t *testing.T, gitHead string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "BUILD.jobs"), []byte("recipe"), 0o644)
	write(t, filepath.Join(dir, "cmd", "tool", "main.go"), []byte("package main"), 0o644)
	write(t, filepath.Join(dir, "scripts", "run.sh"), []byte("#!/bin/sh\n"), 0o755)
	write(t, filepath.Join(dir, ".amberignore"), []byte("*.tmp\n"), 0o644)
	write(t, filepath.Join(dir, "scratch.tmp"), []byte("ignored: "+gitHead), 0o644)
	write(t, filepath.Join(dir, ".git", "HEAD"), []byte(gitHead), 0o644)
	write(t, filepath.Join(dir, ".git", "index"), []byte("index of "+gitHead), 0o644)
	if err := os.Symlink("cmd/tool/main.go", filepath.Join(dir, "main.go")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	return dir
}

// setTimes stamps every file and directory under dir (symlinks excepted:
// os.Chtimes follows them) with ts.
func setTimes(t *testing.T, dir string, ts time.Time) {
	t.Helper()
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink != 0 {
			return err
		}
		return os.Chtimes(p, ts, ts)
	})
	if err != nil {
		t.Fatalf("chtimes walk: %v", err)
	}
}

// rawEntries is every entry of the tree under root, depth first, as stored.
func rawEntries(t *testing.T, s *amber.Store, root key.Key, at string, out map[string]fstree.Entry) {
	t.Helper()
	ents, err := fstree.CollectEntries(root, s.Get)
	if err != nil {
		t.Fatalf("CollectEntries %q: %v", at, err)
	}
	for _, e := range ents {
		p := filepath.Join(at, string(e.Name))
		out[p] = e
		if e.Mode&0o170000 == 0o040000 {
			ck, err := key.Parse(e.ContentKey)
			if err != nil {
				t.Fatalf("%s: content key: %v", p, err)
			}
			rawEntries(t, s, ck, p, out)
		}
	}
}

// TestSourceTreeKeyedByContent: a source tree is keyed by what it holds. Two
// checkouts of one commit — other times on every file and directory, another
// .git, another ignored scratch file, and (whenever the tests do not run as
// root) an owner that is not 0 on disk — get ONE key, so one definition, K
// and F: they share their builds. What a build can observe still keys: a
// file's content, its mode, a link's target, a name.
func TestSourceTreeKeyedByContent(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()

	a := checkout(t, "ref: refs/heads/main")
	b := checkout(t, "ref: refs/heads/feature")
	setTimes(t, a, time.Unix(1_600_000_000, 0))
	setTimes(t, b, time.Unix(1_700_000_000, 123_456_789))

	ka, err := s.IngestSourceDir(ctx, a)
	if err != nil {
		t.Fatalf("IngestSourceDir a: %v", err)
	}
	kb, err := s.IngestSourceDir(ctx, b)
	if err != nil {
		t.Fatalf("IngestSourceDir b: %v", err)
	}
	if ka != kb {
		t.Fatalf("two checkouts of one tree with other times and another .git: keys differ: %s vs %s", ka, kb)
	}
	// The pure builder agrees with the ingest.
	if kp, err := amber.BuildSourceDir(a, func(fstree.Object) error { return nil }); err != nil || kp != ka {
		t.Errorf("BuildSourceDir = %s, %v; want the ingest's %s", kp, err, ka)
	}

	// As stored: uid/gid 0, the cover epoch, the mode kept; no .git, no
	// .amberignore, nothing ignored.
	ents := map[string]fstree.Entry{}
	rawEntries(t, s, ka, "", ents)
	var names []string
	for p, e := range ents {
		names = append(names, p)
		if e.UID != 0 || e.GID != 0 {
			t.Errorf("%s stored with uid/gid %d/%d, want 0/0", p, e.UID, e.GID)
		}
		if e.Mtime != amber.CoverEpochNano {
			t.Errorf("%s stored with mtime %d, want CoverEpochNano", p, e.Mtime)
		}
	}
	slices.Sort(names)
	want := []string{"BUILD.jobs", "cmd", "cmd/tool", "cmd/tool/main.go", "main.go", "scripts", "scripts/run.sh"}
	if !slices.Equal(names, want) {
		t.Errorf("stored entries = %v, want %v", names, want)
	}
	if got := ents["scripts/run.sh"].Mode; got != 0o100755 {
		t.Errorf("scripts/run.sh stored with mode %#o, want 0100755 (the mode is kept)", got)
	}
	if got := ents["BUILD.jobs"].Mode; got != 0o100644 {
		t.Errorf("BUILD.jobs stored with mode %#o, want 0100644", got)
	}
	if got := string(ents["main.go"].LinkTarget); got != "cmd/tool/main.go" {
		t.Errorf("main.go link target %q, want cmd/tool/main.go", got)
	}
	if os.Getuid() == 0 {
		t.Log("running as root: the on-disk owner is 0 already, so the owner half is not exercised")
	}

	// A source ingest IS its own normalization: PruneTree's NormalizeTree
	// (uid/gid 0, epoch mtime) finds nothing left to change.
	if kn, err := s.NormalizeTree(ctx, ka); err != nil || kn != ka {
		t.Errorf("NormalizeTree of a source tree = %s, %v; want the tree itself %s", kn, err, ka)
	}

	// What a build can see does key the tree.
	differs := func(what string, change func(dir string)) {
		t.Helper()
		c := checkout(t, "ref: refs/heads/main")
		change(c)
		kc, err := s.IngestSourceDir(ctx, c)
		if err != nil {
			t.Fatalf("%s: IngestSourceDir: %v", what, err)
		}
		if kc == ka {
			t.Errorf("%s did not change the source key", what)
		}
	}
	differs("a content change", func(dir string) {
		write(t, filepath.Join(dir, "cmd", "tool", "main.go"), []byte("package main // v2"), 0o644)
	})
	differs("a mode change", func(dir string) {
		if err := os.Chmod(filepath.Join(dir, "BUILD.jobs"), 0o755); err != nil {
			t.Fatal(err)
		}
	})
	differs("a link target change", func(dir string) {
		if err := os.Remove(filepath.Join(dir, "main.go")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("scripts/run.sh", filepath.Join(dir, "main.go")); err != nil {
			t.Fatal(err)
		}
	})
	differs("a new file", func(dir string) {
		write(t, filepath.Join(dir, "NEW"), []byte("new"), 0o644)
	})
}

// TestFetchedTreeKeepsMetadata: a fetcher's output is not a source checkout.
// IngestFetchedDir filters like a source ingest (.amberignore honored and
// dropped, .git excluded) but stores every entry's metadata as the fetcher
// wrote it — what jobs-iroh up to 0.36 stored for an import. So other times
// give another key, and with nothing to filter the tree is exactly what a
// verbatim IngestDir stores.
func TestFetchedTreeKeepsMetadata(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()

	dir := checkout(t, "ref: refs/heads/main")
	t1 := time.Unix(1_600_000_000, 0)
	setTimes(t, dir, t1)
	k1, err := s.IngestFetchedDir(ctx, dir)
	if err != nil {
		t.Fatalf("IngestFetchedDir: %v", err)
	}
	if ks, _, err := s.IngestFetchedDirStats(ctx, dir); err != nil || ks != k1 {
		t.Errorf("IngestFetchedDirStats = %s, %v; want %s", ks, err, k1)
	}
	if kp, err := amber.BuildFetchedDir(dir, func(fstree.Object) error { return nil }); err != nil || kp != k1 {
		t.Errorf("BuildFetchedDir = %s, %v; want the ingest's %s", kp, err, k1)
	}

	// Stored as on disk: the files' own owners and times.
	ents := map[string]fstree.Entry{}
	rawEntries(t, s, k1, "", ents)
	var names []string
	for p, e := range ents {
		names = append(names, p)
		info, err := os.Lstat(filepath.Join(dir, p))
		if err != nil {
			t.Fatal(err)
		}
		st := info.Sys().(*syscall.Stat_t)
		if e.UID != uint64(st.Uid) || e.GID != uint64(st.Gid) {
			t.Errorf("%s stored with uid/gid %d/%d, on disk %d/%d", p, e.UID, e.GID, st.Uid, st.Gid)
		}
		if e.Mtime != info.ModTime().UnixNano() {
			t.Errorf("%s stored with mtime %d, on disk %d", p, e.Mtime, info.ModTime().UnixNano())
		}
		if info.Mode()&fs.ModeSymlink == 0 && e.Mtime != t1.UnixNano() {
			t.Errorf("%s stored with mtime %d, want the %d it was stamped with", p, e.Mtime, t1.UnixNano())
		}
	}
	slices.Sort(names)
	want := []string{"BUILD.jobs", "cmd", "cmd/tool", "cmd/tool/main.go", "main.go", "scripts", "scripts/run.sh"}
	if !slices.Equal(names, want) {
		t.Errorf("stored entries = %v, want %v (filtered like a source tree)", names, want)
	}

	// Other times, another key — and another key than the source ingest's.
	setTimes(t, dir, time.Unix(1_700_000_000, 0))
	k2, err := s.IngestFetchedDir(ctx, dir)
	if err != nil {
		t.Fatalf("IngestFetchedDir 2: %v", err)
	}
	if k2 == k1 {
		t.Errorf("a fetched tree with other times kept its key %s: its metadata is not stored", k1)
	}
	ksrc, err := s.IngestSourceDir(ctx, dir)
	if err != nil {
		t.Fatalf("IngestSourceDir: %v", err)
	}
	if ksrc == k2 {
		t.Errorf("a fetched tree and a source tree of one directory share a key")
	}

	// With nothing to filter, a fetched ingest is a verbatim ingest.
	for _, drop := range []string{".git", ".amberignore", "scratch.tmp"} {
		if err := os.RemoveAll(filepath.Join(dir, drop)); err != nil {
			t.Fatal(err)
		}
	}
	setTimes(t, dir, time.Unix(1_700_000_000, 0)) // the removals touched the root's mtime
	kf, err := s.IngestFetchedDir(ctx, dir)
	if err != nil {
		t.Fatalf("IngestFetchedDir 3: %v", err)
	}
	kv, err := s.IngestDir(ctx, dir)
	if err != nil {
		t.Fatalf("IngestDir: %v", err)
	}
	if kf != kv {
		t.Errorf("fetched ingest %s != verbatim ingest %s of a tree with nothing to filter", kf, kv)
	}
	if kf != k2 {
		t.Errorf("fetched ingest %s after removing what it filters != %s before: the filtered entries leaked into the key", kf, k2)
	}
}
