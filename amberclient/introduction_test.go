package amberclient_test

// The client's side of the introduction, end to end on loopback: every
// connection a client makes — control and shards — is introduced with its
// kept key, at a jobs-server (shards at the data endpoints, each for that
// endpoint's own ID) and at a gateway (shards on its one endpoint).

import (
	"context"
	"fmt"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jobs-build/jobs-iroh/amberclient"
	"github.com/jobs-build/jobs-iroh/introduction"
	"github.com/jobs-build/jobs-iroh/introduction/introtest"
	"github.com/jobs-build/jobs-iroh/serve"
)

// attached sums the "shards attached" counts a client logged.
func attached(log *introtest.Log) int {
	n := 0
	for _, rec := range log.Records(map[string]string{"msg": "amberclient: shards attached"}) {
		if a, ok := rec["attached"].(float64); ok {
			n += int(a)
		}
	}
	return n
}

// A sharded push and pull at a jobs-server really attach over the data
// endpoints, and each of those connections came introduced with the
// client's kept key.
func TestShardsIntroducedAtDataEndpoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	srvLogger, srvLog := introtest.NewLog()
	srv := startServerOpts(t, ctx, serve.Options{DataEndpoints: 3, Logger: srvLogger})
	kept := keyFor(t, serve.ALPNAmberAdmin)
	cliLogger, cliLog := introtest.NewLog()
	client, err := amberclient.Dial(ctx, amberclient.Options{
		EndpointID: srv.Endpoint.ID().String(),
		Addrs:      []string{srv.Endpoint.LocalAddr().String()},
		ALPN:       serve.ALPNAmberAdmin,
		BindAddr:   netip.AddrPortFrom(netip.IPv6Loopback(), 0),
		Conns:      4,
		Key:        kept,
		Logger:     cliLogger,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()
	if client.Gateway() {
		t.Fatal("a jobs-server was taken for a gateway")
	}

	src := wideSource(t)
	storeA := openStore(t)
	root, err := storeA.IngestDir(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.PushWithProgress(ctx, storeA, "client-push/shards", root, nil); err != nil {
		t.Fatalf("push: %v", err)
	}
	if got := attached(cliLog); got != 3 {
		t.Fatalf("the push attached %d shards, want 3 (client log: %v)", got, cliLog.Records(nil))
	}
	storeB := openStore(t)
	got, _, err := client.PullWithProgress(ctx, storeB, "client-push/shards", nil)
	if err != nil {
		t.Fatalf("pull: %v", err)
	}
	if got != root {
		t.Fatalf("pulled %s, want %s", got, root)
	}
	if n := attached(cliLog); n != 6 {
		t.Fatalf("push and pull attached %d shards together, want 6", n)
	}
	dest := filepath.Join(t.TempDir(), "restored")
	if err := storeB.Materialize(ctx, got, dest); err != nil {
		t.Fatal(err)
	}
	requireSameFiles(t, src, dest)

	// The server's connect log: one control connection on the main
	// endpoint, the shards at the data endpoints — and every one of them
	// names the kept key, though each came from an endpoint with a key of
	// its own.
	want := kept.Public().String()
	ctrl := srvLog.Records(map[string]string{"msg": "connected", "service": "amber-admin"})
	data := srvLog.Records(map[string]string{"msg": "connected", "service": "amber-admin-data"})
	if len(ctrl) != 1 || len(data) != 3 {
		t.Fatalf("server saw %d control and %d data connections, want 1 and 3", len(ctrl), len(data))
	}
	remotes := map[string]bool{}
	for _, rec := range append(ctrl, data...) {
		if rec["client"] != want {
			t.Errorf("connection %v was introduced as %v, want the kept key %s", rec["remote"], rec["client"], want)
		}
		if rec["remote"] == want {
			t.Errorf("the kept key bound an endpoint: connection from %v", rec["remote"])
		}
		remotes[fmt.Sprint(rec["remote"])] = true
	}
	if len(remotes) != 4 {
		t.Errorf("the 4 connections came from %d endpoint IDs, want a fresh key each", len(remotes))
	}
	if refused := srvLog.Records(map[string]string{"msg": "connection refused"}); len(refused) != 0 {
		t.Errorf("the server refused connections: %v", refused)
	}
}

// At a gateway: the answer says so, a sharded transfer works, and its
// extra connections land on the gateway's one endpoint, each introduced.
func TestGatewayTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// The server the gateway stands in front of names no data endpoints,
	// as a gateway's answers never do.
	srv := startServerOpts(t, ctx, serve.Options{DataEndpoints: 0})
	gw := introtest.StartGateway(t, introtest.GatewayOptions{
		UpstreamID:   srv.Endpoint.ID().String(),
		UpstreamAddr: srv.Endpoint.LocalAddr().String(),
	})
	kept := keyFor(t, serve.ALPNAmberAdmin)
	cliLogger, cliLog := introtest.NewLog()
	client, err := amberclient.Dial(ctx, amberclient.Options{
		EndpointID: gw.ID(),
		Addrs:      []string{gw.Addr()},
		ALPN:       serve.ALPNAmberAdmin,
		BindAddr:   netip.AddrPortFrom(netip.IPv6Loopback(), 0),
		Conns:      4,
		Key:        kept,
		Logger:     cliLogger,
	})
	if err != nil {
		t.Fatalf("dial the gateway: %v", err)
	}
	defer client.Close()
	if !client.Gateway() {
		t.Fatal("Gateway() is false at a gateway")
	}

	src := wideSource(t)
	storeA := openStore(t)
	root, err := storeA.IngestDir(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Push(ctx, storeA, "client-push/gw", root); err != nil {
		t.Fatalf("push through the gateway: %v", err)
	}
	storeB := openStore(t)
	got, err := client.Pull(ctx, storeB, "client-push/gw")
	if err != nil {
		t.Fatalf("pull through the gateway: %v", err)
	}
	if got != root {
		t.Fatalf("pulled %s, want %s", got, root)
	}
	if n := attached(cliLog); n != 6 {
		t.Fatalf("push and pull attached %d shards through the gateway, want 6 (client log: %v)", n, cliLog.Records(nil))
	}
	// Control + three shards, all on the gateway's endpoint, all the kept
	// key's.
	clients := gw.Clients()
	if len(clients) != 4 || gw.Conns(serve.ALPNAmberAdmin) != 4 {
		t.Fatalf("the gateway took %d introductions (%d on the amber ALPN), want 4", len(clients), gw.Conns(serve.ALPNAmberAdmin))
	}
	for _, c := range clients {
		if c != kept.Public().EndpointID() {
			t.Fatalf("a connection was introduced as %s, want the kept key %s", c, kept.Public())
		}
	}
	// It reached the server behind it: the ref is there.
	if _, ok, err := srv.Store.GetKey(ctx, "client-push/gw"); err != nil || !ok {
		t.Fatalf("the pushed ref is not on the server behind the gateway: %v", err)
	}
}

// A shard whose introduction does not come back within the dial's budget
// is closed, never used: the transfer runs on the control stream alone.
func TestSlowShardIntroductionNotUsed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	srv := startServerOpts(t, ctx, serve.Options{DataEndpoints: 0})
	gw := introtest.StartGateway(t, introtest.GatewayOptions{
		UpstreamID:   srv.Endpoint.ID().String(),
		UpstreamAddr: srv.Endpoint.LocalAddr().String(),
		SlowAfter:    1,
		SlowAnswer:   time.Minute,
	})
	cliLogger, cliLog := introtest.NewLog()
	client, err := amberclient.Dial(ctx, amberclient.Options{
		EndpointID: gw.ID(),
		Addrs:      []string{gw.Addr()},
		ALPN:       serve.ALPNAmberAdmin,
		BindAddr:   netip.AddrPortFrom(netip.IPv6Loopback(), 0),
		Conns:      3,
		Key:        keyFor(t, serve.ALPNAmberAdmin),
		Logger:     cliLogger,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	storeA := openStore(t)
	root, err := storeA.IngestDir(ctx, wideSource(t))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := client.Push(ctx, storeA, "client-push/slow", root); err != nil {
		t.Fatalf("push: %v", err)
	}
	if d := time.Since(start); d > 45*time.Second {
		t.Fatalf("the push waited %s for shards that never introduced themselves", d)
	}
	if n := attached(cliLog); n != 0 {
		t.Fatalf("%d shards attached without an answered introduction", n)
	}
	// The shard dials failed IN the introduction (it is part of the dial),
	// so no such connection ever reached the pool.
	failed := cliLog.Records(map[string]string{"msg": "amberclient: pool dial failed"})
	if len(failed) != 2 {
		t.Fatalf("%d shard dials failed, want both: %v", len(failed), cliLog.Records(nil))
	}
	for _, rec := range failed {
		if e := fmt.Sprint(rec["error"]); !strings.Contains(e, "introduction") {
			t.Fatalf("a shard dial failed outside its introduction: %s", e)
		}
	}
	if _, ok, err := srv.Store.GetKey(ctx, "client-push/slow"); err != nil || !ok {
		t.Fatalf("the push did not land: %v", err)
	}
	// Three connections knocked (control and two shards); only the first
	// was answered.
	if n := len(gw.Clients()); n != 3 {
		t.Fatalf("the gateway saw %d introductions, want 3", n)
	}
}

// A gateway that does not take this client closes the connection with a
// code and a reason; Dial hands both on, the reason verbatim.
func TestDialRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for code, reason := range map[uint64]string{
		introduction.CodeNotRegistered: "this key is not registered: add it at https://gateway.example/keys",
		introduction.CodeNotAllowed:    "ada may not use this gateway",
		introduction.CodeUnavailable:   "the gateway could not look the key up; try again later",
	} {
		gw := introtest.StartGateway(t, introtest.GatewayOptions{RefuseCode: code, RefuseReason: reason})
		kept := keyFor(t, serve.ALPNAmberAdmin)
		_, err := amberclient.Dial(ctx, amberclient.Options{
			EndpointID: gw.ID(),
			Addrs:      []string{gw.Addr()},
			ALPN:       serve.ALPNAmberAdmin,
			BindAddr:   netip.AddrPortFrom(netip.IPv6Loopback(), 0),
			Key:        kept,
		})
		r, ok := introduction.AsRefusal(err)
		if !ok {
			t.Fatalf("code %d: Dial = %v, want a refusal", code, err)
		}
		if r.Code != code || r.Reason != reason {
			t.Fatalf("refusal = %d %q, want %d %q", r.Code, r.Reason, code, reason)
		}
		// The gateway did see who asked, once: no second try.
		if c := gw.Clients(); len(c) != 1 || c[0] != kept.Public().EndpointID() {
			t.Fatalf("code %d: the gateway saw %v, want one introduction of the kept key", code, c)
		}
		if gw.Streams() != 0 {
			t.Fatalf("code %d: the client sent %d streams to a gateway that refused it", code, gw.Streams())
		}
	}
}

// A server of another release does not speak this client's ALPN: the dial
// says so in words before TLS's line.
func TestDialOtherRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := startServer(t, ctx)
	opts := amberclient.Options{
		EndpointID: srv.Endpoint.ID().String(),
		Addrs:      []string{srv.Endpoint.LocalAddr().String()},
		// What this server does not serve — as a 0.36 server does not
		// serve the 2.0 protocols.
		ALPN:     "jobs-amber-admin/1.0",
		BindAddr: netip.AddrPortFrom(netip.IPv6Loopback(), 0),
		Key:      keyFor(t, serve.ALPNAmberAdmin),
	}
	check := func(err error) {
		t.Helper()
		if err == nil {
			t.Fatal("the dial succeeded")
		}
		msg := err.Error()
		words := strings.Index(msg, "the server does not speak jobs-amber-admin/1.0: it is of another release of jobs-iroh than this client (0.36 and before speak the 1.0 protocols), or no jobs server: ")
		raw := strings.Index(msg, "no application protocol")
		if words < 0 || raw < 0 || words > raw {
			t.Fatalf("dial error does not explain the ALPN before the raw TLS line:\n%s", msg)
		}
	}
	_, err := amberclient.Dial(ctx, opts)
	check(err)
	_, _, err = amberclient.DialConn(ctx, opts)
	check(err)
}
