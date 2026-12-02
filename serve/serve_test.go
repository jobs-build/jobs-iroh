package serve

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/amber-store/transport-iroh/amberiroh"
	irohkey "github.com/tmc/go-iroh/key"

	"github.com/tmc/go-iroh/iroh"
	"github.com/tmc/go-iroh/netaddr"

	"github.com/jobs-build/jobs-iroh/introduction"
	"github.com/jobs-build/jobs-iroh/natsiroh"
)

// startServer runs a full jobs-server on loopback and returns its handle plus
// a dial helper for one ALPN.
func startServer(t *testing.T, ctx context.Context) (*Server, func(alpn string) *iroh.Conn) {
	t.Helper()
	srv := startServerOpts(t, ctx, Options{})
	return srv, testDialer(t, ctx, srv)
}

// startServerOpts runs a jobs-server on loopback with opts (DataDir, BindAddr
// and Ready are filled in when unset) until the test ends.
func startServerOpts(t *testing.T, ctx context.Context, opts Options) *Server {
	t.Helper()

	ready := make(chan *Server, 1)
	done := make(chan error, 1)
	runCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("server run: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("server did not shut down")
		}
	})
	if opts.DataDir == "" {
		opts.DataDir = t.TempDir()
	}
	opts.BindAddr = netip.AddrPortFrom(netip.IPv6Loopback(), 0)
	opts.Ready = func(s *Server) { ready <- s }
	go func() { done <- Run(runCtx, opts) }()

	select {
	case srv := <-ready:
		return srv
	case <-time.After(30 * time.Second):
		t.Fatal("server not ready")
		return nil
	}
}

// testDialer returns the dial helper of the server tests: one raw connection
// on alpn from a test endpoint. On a client ALPN it dials as a client does —
// the connection is introduced with a kept key before it is handed out; on
// the runner's ALPNs, as a runner does, with no introduction.
func testDialer(t *testing.T, ctx context.Context, srv *Server) func(alpn string) *iroh.Conn {
	t.Helper()
	clientEP, err := iroh.Bind(ctx, iroh.WithBindAddr(netip.AddrPortFrom(netip.IPv6Loopback(), 0)))
	if err != nil {
		t.Fatalf("bind client endpoint: %v", err)
	}
	t.Cleanup(func() { clientEP.Shutdown(ctx) })
	kept := testClientKey(t)
	return func(alpn string) *iroh.Conn {
		addr := netaddr.NewEndpointAddr(srv.Endpoint.ID()).WithIP(srv.Endpoint.LocalAddr())
		conn, err := clientEP.Connect(ctx, addr, alpn)
		if err != nil {
			t.Fatalf("connect %s: %v", alpn, err)
		}
		t.Cleanup(func() { conn.Close() })
		switch alpn {
		case ALPNBuild, ALPNAdmin, ALPNAmberAdmin:
			kind, err := introduction.Send(ctx, conn, kept, clientEP.ID())
			if err != nil {
				t.Fatalf("introduce on %s: %v", alpn, err)
			}
			if kind != introduction.Server {
				t.Fatalf("a jobs-server answered the introduction with %v", kind)
			}
		}
		return conn
	}
}

// testClientKey is a client's kept key for a dial of a client ALPN.
func testClientKey(t *testing.T) irohkey.SecretKey {
	t.Helper()
	sk, err := irohkey.GenerateSecretKey()
	if err != nil {
		t.Fatal(err)
	}
	return sk
}

func TestNATSTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, dial := startServer(t, ctx)
	conn := dial(ALPNRunnerNATS)

	nc, err := natsiroh.Connect(natsiroh.StaticConn(conn))
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()

	sub, err := nc.SubscribeSync("jobs.test")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Publish("jobs.test", []byte("via server")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if _, err := sub.NextMsg(5 * time.Second); err != nil {
		t.Fatalf("next msg: %v", err)
	}
}

func TestAmberRefListOverAdminALPN(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	srv, dial := startServer(t, ctx)

	// Publish a ref server-side, then list it over the sync protocol.
	k, err := srv.Store.IngestFile(ctx, []byte("hello jobs-iroh"))
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if err := srv.Store.PutRef(ctx, "smoke", k); err != nil {
		t.Fatalf("put ref: %v", err)
	}

	conn := dial(ALPNAmberAdmin)
	stream, err := conn.OpenStreamConn(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()

	if err := amberiroh.WriteMsg(stream, amberiroh.Msg{Type: amberiroh.TRefList}); err != nil {
		t.Fatalf("write ref-list request: %v", err)
	}
	msg, err := amberiroh.ReadMsg(stream)
	if err != nil {
		t.Fatalf("read ref-list reply: %v", err)
	}
	if msg.Type != amberiroh.TRefs {
		t.Fatalf("got frame type %d, want TRefs", msg.Type)
	}
	found := false
	for _, r := range msg.Refs {
		if r.Name == "smoke" {
			found = true
		}
	}
	if !found {
		t.Fatalf("ref %q not in listing (%d refs)", "smoke", len(msg.Refs))
	}
}

func TestDataEndpointRecSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ep, err := iroh.Bind(ctx, iroh.WithBindAddr(netip.MustParseAddrPort("127.0.0.1:0")))
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Shutdown(context.Background())

	seeded := []netip.AddrPort{netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), ep.LocalAddr().Port())}
	rec := dataEndpointRec(ep, seeded)

	id, err := irohkey.EndpointIDFromSlice(rec.ID)
	if err != nil {
		t.Fatalf("rec ID: %v", err)
	}
	if id != ep.ID() {
		t.Fatalf("rec ID %s, want endpoint's %s", id, ep.ID())
	}
	found := false
	for _, s := range rec.Addrs {
		ta, err := netaddr.ParseTransportAddr(s)
		if err != nil {
			t.Fatalf("advertised candidate %q does not parse: %v", s, err)
		}
		if ip, ok := ta.(netaddr.IPAddr); ok && ip.Addr == seeded[0] {
			found = true
		}
	}
	if !found {
		t.Fatalf("seeded addr %s missing from advertised candidates %v", seeded[0], rec.Addrs)
	}
}
