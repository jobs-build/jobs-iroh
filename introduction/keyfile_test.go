package introduction

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	irohkey "github.com/tmc/go-iroh/key"
)

func TestKeyFileMadeOnce(t *testing.T) {
	// A data directory that is not there yet: the first use makes it.
	dir := filepath.Join(t.TempDir(), "data")
	const n = 20
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			sk, err := LoadOrCreateKey(dir)
			if err == nil {
				ids[i] = sk.Public().String()
			}
			errs[i] = err
		}()
	}
	close(start)
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("caller %d got key %s, caller 0 %s: twenty at once must end with one key", i, ids[i], ids[0])
		}
	}

	// The file: 64 hex characters of the seed and a line feed, mode 0600,
	// and nothing left beside it.
	path := filepath.Join(dir, KeyFile)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 65 || b[64] != '\n' {
		t.Fatalf("key file is %d bytes %q, want 64 hex characters and a line feed", len(b), b)
	}
	seed, err := hex.DecodeString(string(b[:64]))
	if err != nil || string(b[:64]) != strings.ToLower(string(b[:64])) {
		t.Fatalf("key file %q is not lower-case hex: %v", b, err)
	}
	if got := seedOf(t, seed); got != ids[0] {
		t.Fatalf("the file's seed gives %s, the callers got %s", got, ids[0])
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v, want 0600", info.Mode().Perm())
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 1 {
		var names []string
		for _, e := range ents {
			names = append(names, e.Name())
		}
		t.Fatalf("data dir holds %v, want only %s", names, KeyFile)
	}

	// And it is kept: a later call reads the same key.
	again, err := LoadOrCreateKey(dir)
	if err != nil || again.Public().String() != ids[0] {
		t.Fatalf("second load: %v, %v", again.Public(), err)
	}
}

func seedOf(t *testing.T, seed []byte) string {
	t.Helper()
	if len(seed) != 32 {
		t.Fatalf("seed is %d bytes", len(seed))
	}
	var s [32]byte
	copy(s[:], seed)
	return irohkey.NewSecretKey(s).Public().String()
}

func TestKeyFileBrokenIsNotReplaced(t *testing.T) {
	for name, content := range map[string]string{
		"empty":     "",
		"short":     "abcd\n",
		"not hex":   strings.Repeat("z", 64) + "\n",
		"too long":  strings.Repeat("ab", 33) + "\n",
		"two lines": strings.Repeat("ab", 32) + "\n" + strings.Repeat("cd", 32) + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, KeyFile)
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadOrCreateKey(dir); err == nil {
				t.Fatal("a broken key file gave a key")
			} else if !strings.Contains(err.Error(), path) {
				t.Fatalf("error %q does not name the file", err)
			}
			got, err := os.ReadFile(path)
			if err != nil || string(got) != content {
				t.Fatalf("the broken file was touched: %q, %v", got, err)
			}
		})
	}
}

// A key file that cannot be read (here: a directory in its place) is an
// error too, not a reason to make a new key.
func TestKeyFileUnreadable(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, KeyFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOrCreateKey(dir); err == nil {
		t.Fatal("a directory in the key's place gave a key")
	}
}

// Surrounding white space is read over, as serve's server.key does.
func TestKeyFileTrims(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, KeyFile), []byte("  "+strings.Repeat("01", 32)+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sk, err := LoadOrCreateKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	if sk.Public() != seedKey(1).Public() {
		t.Fatalf("got key %s", sk.Public())
	}
}
