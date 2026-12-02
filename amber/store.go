// Package amber is the jobs-iroh content-addressed store seam over
// github.com/amber-store/core: an embedded, in-process
// store — no daemon, no HTTP, no signing. A Store owns the two core pieces
// under one directory (<dir>/packstore for objects, <dir>/refs for name→key
// references) plus the tree-assembly and ref conventions the rest of
// jobs-iroh builds on.
//
// Identity-critical parameters are pinned HERE and nowhere else: the byte
// chunker (core's library defaults, taken by name: 32 KiB / 512 KiB / 1 MiB)
// and the item-chunker bit width (7) match the amber CLI, so identical
// content produces identical keys across systems and dedups against existing
// stores. Never change them — that would silently fork every content key.
//
// Concurrency (verified against the packstore/refstore sources of core
// v0.12.0): the core halves no longer make a store one process's.
// packstore.Open takes only a SHARED flock on its directory — any number of
// processes may open one packstore — and the refstore is a SQLite database
// (<dir>/refs/refs.sqlite) that serializes writers across processes by
// itself. jobs-iroh still relies on a store having exactly one owner (one GC
// collector a store, the client's store.lock choreography), so Open takes
// the store's OWN lock: an exclusive non-blocking flock on <dir>/lock, held
// until Close. A second Open of the same directory — from this or any other
// process — fails with an error wrapping unix.EWOULDBLOCK. Within the owning
// process both halves are safe for concurrent use: packstore reads
// (Get/Has/GetRecord) take only a read lock, the write path (Put/WriteBatch)
// is serialized by an append mutex; refstore reads never block and writes
// are serialized. packstore.Put is idempotent — it Has-checks first and
// returns success without writing when the key is already present, and a
// concurrent duplicate that loses the append race is dropped against the
// active-segment index — so re-puts of identical content are safe and cheap.
// A failed fsync poisons the packstore write path permanently (sticky
// error): reads continue, writes fail until the store is reopened.
//
// Objects are stored zstd-compressed (core compresses only when asked);
// compression is a property of the record on disk and changes no key.
//
// A store written by jobs-iroh 0.36 or before (core 0.0.7: another key
// layout, segment format 1, references in Pebble) is refused with
// ErrOldStore before anything in the directory is touched — see oldstore.go.
package amber

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/amber-store/core/amberpack"
	"github.com/amber-store/core/key"
	"github.com/amber-store/core/packstore"
	"github.com/amber-store/core/refstore"
	"golang.org/x/sys/unix"
)

// Store owns an open amber-store-core store: a packstore (objects) and a
// refstore (references) under one directory. It is single-process by
// construction — Open holds an exclusive flock on <dir>/lock until Close —
// and safe for concurrent use within that process.
type Store struct {
	objects *packstore.Store
	refs    *refstore.Store
	// lock is the open <dir>/lock file carrying the store's exclusive
	// flock; closing it releases the lock.
	lock *os.File

	// observe, when set, is called with the name of every reference read
	// that found its record (GetRef/GetKey) — the GC access-tracking seam.
	// Set once before the store serves traffic; not synchronized.
	observe func(name string)
	// guard, when set, brackets every PutRef with the collector's
	// PrepareRef so a reference published mid-mark keeps its closure.
	guard RefGuard
}

// lockFile is the name of the store's own lock file under its directory.
const lockFile = "lock"

// storeCompression is what every object this store writes is compressed
// with. It changes no key: a key is over the object's bytes, compression is
// the record's encoding on disk.
var storeCompression = amberpack.Compression{Algorithm: amberpack.Zstd}

// Open opens (creating if necessary) the store rooted at dir: objects in
// <dir>/packstore (zstd-compressed), references in <dir>/refs. Both halves
// are opened with synchronous durability (every acknowledged write is
// fsynced).
//
// A store is one process's: Open takes an exclusive, non-blocking flock on
// <dir>/lock and Close releases it. While another Store — in this process or
// any other — has dir open, Open fails with an error that wraps
// unix.EWOULDBLOCK.
//
// A store of jobs-iroh 0.36 or before is refused with an error wrapping
// ErrOldStore, and nothing in dir is created or changed by the attempt.
func Open(dir string) (*Store, error) {
	// Before ANY write — the lock file and the MkdirAlls included: core
	// 0.12.0 would otherwise migrate an old refstore in place.
	if IsOldStore(dir) {
		return nil, fmt.Errorf("amber: %s: %w", dir, ErrOldStore)
	}
	for _, sub := range []string{"packstore", "refs"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, fmt.Errorf("amber: creating %s: %w", filepath.Join(dir, sub), err)
		}
	}
	lock, err := lockStore(dir)
	if err != nil {
		return nil, err
	}
	objects, err := packstore.Open(filepath.Join(dir, "packstore"),
		packstore.WithSync(true), packstore.WithCompression(storeCompression))
	if err != nil {
		lock.Close()
		return nil, err
	}
	refs, err := refstore.Open(filepath.Join(dir, "refs"), true /* sync */)
	if err != nil {
		objects.Close()
		lock.Close()
		return nil, err
	}
	return &Store{objects: objects, refs: refs, lock: lock}, nil
}

// lockStore takes the store's exclusive flock on <dir>/lock without
// blocking. The returned file holds the lock until it is closed (or the
// process dies — the kernel drops a flock with its last descriptor).
func lockStore(dir string) (*os.File, error) {
	path := filepath.Join(dir, lockFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("amber: open store lock: %w", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("amber: store %s is held open by another process (or by another Store in this one): %w", dir, err)
		}
		return nil, fmt.Errorf("amber: lock %s: %w", path, err)
	}
	return f, nil
}

// Close closes both halves (objects, then refs), then releases the store's
// lock, and joins their errors.
func (s *Store) Close() error {
	// The lock goes LAST: another process may take the store the moment it
	// is released, and must find both halves closed.
	oerr, rerr := s.objects.Close(), s.refs.Close()
	lerr := s.lock.Close()
	if errors.Is(lerr, os.ErrClosed) {
		lerr = nil // a second Close: the lock went with the first
	}
	return errors.Join(oerr, rerr, lerr)
}

// Get returns the object bytes stored under k. The returned slice is
// caller-owned. Absent keys return packstore.ErrNotFound.
func (s *Store) Get(k key.Key) ([]byte, error) {
	return s.objects.Get(k)
}

// Has reports whether an object is stored under k.
func (s *Store) Has(k key.Key) (bool, error) {
	return s.objects.Has(k)
}

// Objects exposes the underlying packstore — the escape hatch for sync
// protocols that need the raw object surface (GetRecord/Missing/WriteParallel;
// amber-store-iroh's server.New takes exactly this).
func (s *Store) Objects() *packstore.Store { return s.objects }

// RefStore exposes the underlying refstore — the raw name→record surface the
// sync protocols serve.
func (s *Store) RefStore() *refstore.Store { return s.refs }

// getFunc returns the fstree-shaped get plugged into all tree reads, bound to
// the object store and failing fast once ctx is done. The embedded packstore
// itself takes no context (reads are local mmap/pread and effectively
// instant); this wrapper is the cancellation seam for the tree walks, which
// call get once per visited object.
func (s *Store) getFunc(ctx context.Context) func(key.Key) ([]byte, error) {
	return func(k key.Key) ([]byte, error) {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		return s.objects.Get(k)
	}
}

// RefGuard is the GC write-barrier seam around reference publication.
// *gc.Collector satisfies it directly. Exactly one of commit/abort must be
// called after PrepareRef returns nil.
type RefGuard interface {
	PrepareRef(root key.Key) (commit, abort func(), err error)
}

// SetObserver installs the ref-read hook. Call before serving traffic.
func (s *Store) SetObserver(f func(name string)) { s.observe = f }

// SetRefGuard installs the reference write barrier. Call before serving
// traffic; nil keeps the unguarded behavior (runner/registry private
// stores, tests).
func (s *Store) SetRefGuard(g RefGuard) { s.guard = g }
