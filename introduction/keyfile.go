package introduction

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	irohkey "github.com/tmc/go-iroh/key"
)

// KeyFile is the name of the kept key's file in a data directory.
const KeyFile = "client.key"

// LoadOrCreateKey returns the kept key of the data directory dir: the one
// ed25519 key a machine's user has, in <dir>/client.key — 64 hex characters
// of the seed and a line feed, mode 0600. It is made at first use, by
// whichever command needs it first: written under a temporary name and
// hard-linked into place, so that commands starting at once end with one
// key (a link fails when the name is taken; the loser reads the winner's).
// A file that is there but holds no key is an error and is never replaced:
// the key is who this client is to a gateway.
func LoadOrCreateKey(dir string) (irohkey.SecretKey, error) {
	path := filepath.Join(dir, KeyFile)
	if sk, err := readKey(path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return sk, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return irohkey.SecretKey{}, fmt.Errorf("client key: %w", err)
	}
	sk, err := irohkey.GenerateSecretKey()
	if err != nil {
		return irohkey.SecretKey{}, fmt.Errorf("client key: %w", err)
	}
	tmp, err := os.CreateTemp(dir, KeyFile+".tmp-*")
	if err != nil {
		return irohkey.SecretKey{}, fmt.Errorf("client key: %w", err)
	}
	defer os.Remove(tmp.Name())
	seed := sk.Bytes()
	_, werr := tmp.WriteString(hex.EncodeToString(seed[:]) + "\n")
	if werr == nil {
		werr = tmp.Chmod(0o600) // CreateTemp makes 0600 already; said, not assumed
	}
	if werr == nil {
		werr = tmp.Sync()
	}
	if cerr := tmp.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		return irohkey.SecretKey{}, fmt.Errorf("client key: write %s: %w", tmp.Name(), werr)
	}
	if err := os.Link(tmp.Name(), path); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return irohkey.SecretKey{}, fmt.Errorf("client key: %w", err)
		}
		// Another command made the key in the meantime: it is the key.
		return readKey(path)
	}
	return sk, nil
}

// readKey parses a key file. The file is complete whenever it is there (it
// is linked into place whole), so anything but a key in it is damage.
func readKey(path string) (irohkey.SecretKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return irohkey.SecretKey{}, err
		}
		return irohkey.SecretKey{}, fmt.Errorf("client key: %w", err)
	}
	s := strings.TrimSpace(string(b))
	seed, err := hex.DecodeString(s)
	if err != nil || len(seed) != irohkey.SeedSize {
		return irohkey.SecretKey{}, fmt.Errorf("client key: %s does not hold a key (64 hex characters): it is not replaced, because the key is who this client is — restore it, or remove it to get a new key", path)
	}
	return irohkey.SecretKeyFromSlice(seed)
}
