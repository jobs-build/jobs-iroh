package amberclient

import (
	"testing"

	irohkey "github.com/tmc/go-iroh/key"
)

// testKey is a client's kept key for a test's dials of a client ALPN.
func testKey(t *testing.T) irohkey.SecretKey {
	t.Helper()
	sk, err := irohkey.GenerateSecretKey()
	if err != nil {
		t.Fatal(err)
	}
	return sk
}
