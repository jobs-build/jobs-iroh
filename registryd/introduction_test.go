package registryd_test

// The registry as a 0.37 client: it keeps a key of its own and introduces
// both of its dials with it; a gateway or a refusal ends its start, and
// later meets one as a 503; no answer at all lets it start and serve what
// it has.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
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
	"github.com/jobs-build/jobs-iroh/registryd"
	"github.com/jobs-build/jobs-iroh/serve"
)

// A pull and a tag list at a jobs-server: both of the registry's dials (the
// store, and the admin API for the tags) come introduced with the key the
// registry keeps in its data directory.
func TestRegistryIntroducesItself(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	logger, log := introtest.NewLog()
	srv, _ := startServer(t, ctx, func(o *serve.Options) { o.Logger = logger; o.DataEndpoints = 2 })
	st := fixtureStore(t)
	ac := dialAmber(t, ctx, srv)
	k, _ := pushServerBuild(t, ctx, st, ac, "apps/hello")

	host, dataDir, _ := startRegistry(t, ctx, srv, nil)
	validateImage(t, pullImage(t, ctx, host, k))
	var tags struct {
		Tags []string `json:"tags"`
	}
	getJSON(t, "http://"+host+"/v2/jobs/tags/list", &tags)
	if !contains(tags.Tags, k.String()) {
		t.Fatalf("tag list %v lacks %s", tags.Tags, k)
	}

	sk, err := introduction.LoadOrCreateKey(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dataDir, introduction.KeyFile))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the registry's key file: %v, %v", info, err)
	}
	kept := sk.Public().String()
	seen := map[string]int{}
	for _, rec := range log.Records(map[string]string{"msg": "connected", "client": kept}) {
		seen[rec["service"].(string)]++
	}
	// The store dial (its shards land on the data endpoints) and the
	// admin dial of the tag list (one for each of its two prefixes).
	if seen["amber-admin"] != 1 || seen["admin"] != 2 || seen["amber-admin-data"] == 0 {
		t.Fatalf("connections introduced with the registry's key: %v", seen)
	}
	if refused := log.Records(map[string]string{"msg": "connection refused"}); len(refused) != 0 {
		t.Fatalf("the server refused the registry: %v", refused)
	}
}

// runRegistry starts registryd against a server by ID and address and
// returns its run error channel and, once it listens, its host.
func runRegistry(t *testing.T, ctx context.Context, id, addr, dataDir string) (ready <-chan net.Addr, done <-chan error, stop func()) {
	t.Helper()
	r := make(chan net.Addr, 1)
	d := make(chan error, 1)
	exited := make(chan struct{})
	runCtx, cancel := context.WithCancel(ctx)
	go func() {
		defer close(exited)
		d <- registryd.Run(runCtx, registryd.Options{
			ServerID: id,
			Addrs:    []string{addr},
			DataDir:  dataDir,
			Listen:   "127.0.0.1:0",
			BindAddr: netip.AddrPortFrom(netip.IPv6Loopback(), 0),
			Ready:    func(a net.Addr) { r <- a },
		})
	}()
	stop = func() {
		cancel()
		select {
		case <-exited:
		case <-time.After(30 * time.Second):
			t.Error("registry did not shut down")
		}
	}
	t.Cleanup(stop)
	return r, d, stop
}

// A gateway does not serve a registry, and a server that refuses its key
// will not change its mind: the registry exits at start with the sentence,
// or the server's reason, having sent nothing but its introduction.
func TestRegistryExitsWhenUnwelcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const reason = "this key is not registered: add it at https://gateway.example/keys"
	for name, tc := range map[string]struct {
		opts introtest.GatewayOptions
		want string
	}{
		"a gateway":        {introtest.GatewayOptions{}, "jobs-registry is not served by a gateway"},
		"not registered":   {introtest.GatewayOptions{RefuseCode: introduction.CodeNotRegistered, RefuseReason: reason}, "the server refused this registry: " + reason},
		"may not use this": {introtest.GatewayOptions{RefuseCode: introduction.CodeNotAllowed, RefuseReason: "registries may not pull here"}, "the server refused this registry: registries may not pull here"},
		"try again later":  {introtest.GatewayOptions{RefuseCode: introduction.CodeUnavailable, RefuseReason: "the directory is down; try again later"}, "the server refused this registry: the directory is down; try again later"},
	} {
		t.Run(name, func(t *testing.T) {
			gw := introtest.StartGateway(t, tc.opts)
			dataDir := t.TempDir()
			ready, done, _ := runRegistry(t, ctx, gw.ID(), gw.Addr(), dataDir)
			select {
			case err := <-done:
				if err == nil || err.Error() != tc.want {
					t.Fatalf("the registry ended with %v, want %q", err, tc.want)
				}
			case addr := <-ready:
				t.Fatalf("the registry started (listening on %s)", addr)
			case <-time.After(30 * time.Second):
				t.Fatal("the registry neither started nor exited")
			}
			if gw.Streams() != 0 {
				t.Fatalf("the registry sent %d streams", gw.Streams())
			}
			// The key it was turned away with is the one it keeps.
			sk, err := introduction.LoadOrCreateKey(dataDir)
			if err != nil || len(gw.Clients()) != 1 || gw.Clients()[0] != sk.Public().EndpointID() {
				t.Fatalf("the gateway met %v, the registry keeps %v (%v)", gw.Clients(), sk.Public(), err)
			}
		})
	}
}

func getStatus(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var body struct {
		Errors []struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"errors"`
	}
	if json.Unmarshal(b, &body) == nil && len(body.Errors) == 1 {
		return resp.StatusCode, body.Errors[0].Code + ": " + body.Errors[0].Message
	}
	return resp.StatusCode, string(b)
}

// No answer is not an answer: a registry whose server says nothing for the
// ten seconds of its start check starts all the same and serves what it
// has. When a later dial then meets a gateway, or a refusal, the request is
// a 503 with the sentence, and nothing is sent on that connection.
func TestRegistryStartsWithoutAnAnswer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	// First a registry at a real server, to have something in its store.
	srv, stopServer := startServer(t, ctx)
	st := fixtureStore(t)
	ac := dialAmber(t, ctx, srv)
	k, _ := pushServerBuild(t, ctx, st, ac, "apps/hello")
	host, dataDir, stopRegistry := startRegistry(t, ctx, srv, nil)
	validateImage(t, pullImage(t, ctx, host, k))
	stopRegistry()
	ac.Close()
	stopServer()

	// Now the same data directory, pointed at something that takes the
	// connection and says nothing.
	gw := introtest.StartGateway(t, introtest.GatewayOptions{})
	gw.Hold()
	start := time.Now()
	ready, done, _ := runRegistry(t, ctx, gw.ID(), gw.Addr(), dataDir)
	select {
	case addr := <-ready:
		host = addr.String()
	case err := <-done:
		t.Fatalf("the registry did not start without an answer: %v", err)
	case <-time.After(40 * time.Second):
		t.Fatal("the registry is still waiting for its server")
	}
	if d := time.Since(start); d < 8*time.Second || d > 25*time.Second {
		t.Fatalf("the start check took %s, want about its 10 seconds", d)
	}
	// It serves what it has: the image pulled before, from its own store
	// and records, with no server.
	validateImage(t, pullImage(t, ctx, host, k))

	// The server "comes back" as a gateway: a request that has to dial is
	// a 503 with the registry's sentence; what is local still serves.
	gw.Release()
	unknown := ingestDir(t, ctx, st, map[string]string{"never": "pushed"})
	before := gw.Streams()
	code, msg := getStatus(t, "http://"+host+"/v2/jobs/manifests/"+unknown.String())
	if code != http.StatusServiceUnavailable || msg != "UNAVAILABLE: jobs-registry is not served by a gateway" {
		t.Fatalf("manifest of an unknown build at a gateway: %d %q", code, msg)
	}
	code, msg = getStatus(t, "http://"+host+"/v2/jobs/tags/list")
	if code != http.StatusServiceUnavailable || msg != "UNAVAILABLE: jobs-registry is not served by a gateway" {
		t.Fatalf("tag list at a gateway: %d %q", code, msg)
	}
	if n := gw.Streams() - before; n != 0 {
		t.Fatalf("the registry sent %d streams to a gateway", n)
	}
	validateImage(t, pullImage(t, ctx, host, k))

	// …or as a server that refuses the registry's key: 503 with the
	// server's reason.
	gw.Refuse(introduction.CodeNotAllowed, "registries may not pull here")
	code, msg = getStatus(t, "http://"+host+"/v2/jobs/manifests/"+unknown.String())
	if code != http.StatusServiceUnavailable || msg != "UNAVAILABLE: the server refused this registry: registries may not pull here" {
		t.Fatalf("manifest at a server that refuses the registry: %d %q", code, msg)
	}
	code, msg = getStatus(t, "http://"+host+"/v2/jobs/tags/list")
	if code != http.StatusServiceUnavailable || !strings.HasSuffix(msg, "registries may not pull here") {
		t.Fatalf("tag list at a server that refuses the registry: %d %q", code, msg)
	}
	if gw.Streams() != before {
		t.Fatal("the registry sent streams to a server that refused it")
	}
}

// A registry's data directory of 0.36 is refused with the line that names
// what to remove, and is left as it was.
func TestRegistryRefusesOldData(t *testing.T) {
	dataDir := t.TempDir()
	for _, p := range []string{"store/refs/MANIFEST-000001", "store/packstore/x", "repos/abc.json", "blobs/sha256/def"} {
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
	err := registryd.Run(t.Context(), registryd.Options{
		ServerID: strings.Repeat("ab", 32),
		Addrs:    []string{"[::1]:1"},
		DataDir:  dataDir,
		Listen:   "127.0.0.1:0",
		Ready:    func(net.Addr) { t.Error("the registry started on data of 0.36") },
	})
	if !errors.Is(err, amber.ErrOldStore) {
		t.Fatalf("Run = %v, want amber.ErrOldStore", err)
	}
	for _, want := range []string{dataDir, "jobs-registry", "store/", "repos/", "blobs/"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the line does not name %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "client.key") {
		t.Errorf("the line tells the operator to remove the key: %v", err)
	}
	if after := list(); after != before {
		t.Fatalf("a refused start changed the data directory:\n%s", after)
	}
}
