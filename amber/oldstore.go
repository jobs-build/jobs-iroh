package amber

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ErrOldStore is wrapped by Open's error when the directory holds a store
// written by jobs-iroh 0.36 or before (amber-store/core 0.0.7). Such a store
// is of another key family (core 0.9.0 reversed a key's layout) and of an
// older segment format; there is no conversion. Every binary turns it into
// the operator's line with OldDataError.
var ErrOldStore = errors.New("store of jobs-iroh 0.36 or before")

// The sign of an old store is Pebble's, in the store's refs/ directory:
// core 0.0.7 kept references in a Pebble DB, which writes a MANIFEST-<n>
// file at its first open — so every 0.36 store has one, an empty one
// included — and no store of core 0.12.0 (SQLite, refs/refs.sqlite) ever
// has one. core 0.12.0's refstore.Open IMPORTS such a Pebble DB without a
// word and moves its files to refs/pebble-migrated/; a directory that went
// through that (an old store somebody opened with a new core, or an old
// refs/ beside a removed packstore/) holds references to keys of the old
// family, so the leftover directory is the sign too.
//
// Neither the packstore's segment version nor its error message is enough:
// a 0.36 store without a sealed or active segment opens without complaint.
const (
	pebbleManifestPrefix = "MANIFEST-"
	pebbleMigratedDir    = "pebble-migrated"
)

// IsOldStore reports whether dir (a store directory, as given to Open) holds
// a store of jobs-iroh 0.36 or before. It only reads: nothing in dir is
// created or changed. A missing or unreadable directory is not an old store.
func IsOldStore(dir string) bool {
	ents, err := os.ReadDir(filepath.Join(dir, "refs"))
	if err != nil {
		return false
	}
	for _, e := range ents {
		name := e.Name()
		if name == pebbleMigratedDir || strings.HasPrefix(name, pebbleManifestPrefix) {
			return true
		}
	}
	return false
}

// OldDataError is the line a binary refuses to start with when its data
// directory holds data of jobs-iroh 0.36 or before: one line that names the
// directory and what to remove from it (paths relative to dataDir, e.g.
// "store/", "nats/", "refaccess.cbor"). program is the binary's name as the
// operator knows it ("jobs-server"). The error wraps ErrOldStore.
func OldDataError(program, dataDir string, remove ...string) error {
	return &oldDataError{text: fmt.Sprintf("%s holds data of jobs-iroh 0.36 or before, which this release cannot read "+
		"(other keys and an older store format; there is no conversion): "+
		"stop %s, remove %s from it and start again — everything is built once more",
		dataDir, program, strings.Join(remove, ", "))}
}

// oldDataError carries OldDataError's line and wraps ErrOldStore without
// adding the sentinel's text to it.
type oldDataError struct{ text string }

func (e *oldDataError) Error() string { return e.text }
func (e *oldDataError) Unwrap() error { return ErrOldStore }
