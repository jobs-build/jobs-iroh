package serve

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jobs-build/jobs-iroh/amber"
)

// The data directory's format marker. A jobs-server's data is more than its
// store: nats/ holds queued jobs, results, failures and statuses under node
// names and keys, and refaccess.cbor the GC's pins and clocks, by ref name.
// All of them are of one family of keys — and 0.37 (amber-store/core 0.12.0)
// computes other keys than 0.36 did for the same bytes, with no conversion.
// A new store on an old nats/ would schedule against nodes nothing can ever
// satisfy; a new store on an old refaccess.cbor would hold pins for refs
// that will never exist again.
//
// So the server writes <data-dir>/format at its first start and refuses a
// data directory that has data but no marker: that is data of 0.36 or
// before. server.key alone is a first start — the key (and so the server's
// endpoint ID) is meant to be kept over the move.
const (
	formatFile = "format"
	// dataFormat is what this release writes and reads. Raise it whenever a
	// release cannot run on the data of the one before, and say in
	// checkDataFormat what the operator has to do.
	dataFormat = "2" // 0.37: amber-store/core 0.12.0 keys, the 2.0 client ALPNs
)

// oldDataPaths is what an operator removes from a data directory of 0.36:
// everything keyed by the old keys. server.key stays.
var oldDataPaths = []string{"store/", "nats/", "refaccess.cbor"}

// checkDataFormat decides whether this release may run on dataDir, and
// marks a fresh directory as its own. It writes nothing into a directory it
// refuses.
func checkDataFormat(dataDir string) error {
	path := filepath.Join(dataDir, formatFile)
	b, err := os.ReadFile(path)
	switch {
	case err == nil:
		if got := strings.TrimSpace(string(b)); got != dataFormat {
			return fmt.Errorf("%s is of data format %q and this release of jobs-server reads format %s: it was written by another release of jobs-iroh — run that one, or start this one on a new data directory", dataDir, got, dataFormat)
		}
		return nil
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("read data format marker: %w", err)
	}
	// No marker: a first start, or data of a release that wrote none.
	for _, p := range oldDataPaths {
		if _, err := os.Lstat(filepath.Join(dataDir, strings.TrimSuffix(p, "/"))); err == nil {
			return amber.OldDataError("jobs-server", dataDir, oldDataPaths...)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("check data directory: %w", err)
		}
	}
	// Written before store/ and nats/ are made, so that a start that dies
	// in between leaves a directory this release still takes.
	if err := os.WriteFile(path, []byte(dataFormat+"\n"), 0o644); err != nil {
		return fmt.Errorf("write data format marker: %w", err)
	}
	return nil
}
