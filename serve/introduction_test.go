package serve

// The server's side of the introduction (package introduction): a
// connection of a client ALPN is served only once it introduced itself — at
// the main endpoint and at each data endpoint, there for that endpoint's own
// ID — and the runner's ALPNs are served as they come.

import (
	"context"
	"io"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/amber-store/transport-iroh/amberiroh"
	"github.com/tmc/go-iroh/iroh"
	irohkey "github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"

	"github.com/jobs-build/jobs-iroh/api"
	"github.com/jobs-build/jobs-iroh/introduction"
)

// rawDial connects a fresh endpoint to target on alpn and sends nothing.
func rawDial(t *testing.T, ctx context.Context, target *iroh.Endpoint, alpn string) (*iroh.Conn, *iroh.Endpoint) {
	t.Helper()
	ep, err := iroh.Bind(ctx, iroh.WithBindAddr(netip.AddrPortFrom(target.LocalAddr().Addr(), 0)))
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	t.Cleanup(func() { ep.Shutdown(context.Background()) })
	conn, err := ep.Connect(ctx, netaddr.NewEndpointAddr(target.ID()).WithIP(target.LocalAddr()), alpn)
	if err != nil {
		t.Fatalf("connect %s: %v", alpn, err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn, ep
}

// wantClosed waits for the server to close conn and asserts the close is a
// refusal with code 4 whose reason holds want.
func wantClosed(t *testing.T, conn *iroh.Conn, within time.Duration, want string) {
	t.Helper()
	select {
	case <-conn.Context().Done():
	case <-time.After(within):
		t.Fatalf("the server did not close the connection within %s", within)
	}
	r, ok := introduction.AsRefusal(context.Cause(conn.Context()))
	if !ok {
		t.Fatalf("connection ended with %v, want a refusal", context.Cause(conn.Context()))
	}
	if r.Code != introduction.CodeBadIntroduction || !strings.Contains(r.Reason, want) {
		t.Fatalf("closed with code %d %q, want code 4 and %q", r.Code, r.Reason, want)
	}
}

// pullUnknown asks the amber protocol for a ref that is not there: the
// TErr answer shows the connection is served.
func pullUnknown(t *testing.T, ctx context.Context, conn *iroh.Conn) {
	t.Helper()
	stream, err := conn.OpenStreamConn(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	if err := amberiroh.WriteMsg(stream, amberiroh.Msg{Type: amberiroh.TPull, Name: "no/such-ref"}); err != nil {
		t.Fatalf("write: %v", err)
	}
	m, err := amberiroh.ReadMsg(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if m.Type != amberiroh.TErr || m.Code != amberiroh.CodeUnknownRef {
		t.Fatalf("answer type %d code %q, want TErr unknown-ref", m.Type, m.Code)
	}
}

func TestClientALPNsNeedAnIntroduction(t *testing.T) {
	// The subtests run in parallel, after this function returned: the
	// context ends with the test (t.Cleanup), not with the function.
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	t.Cleanup(cancel)
	srv := startServerOpts(t, ctx, Options{DataEndpoints: 2})
	if len(srv.DataEndpoints) != 2 {
		t.Fatalf("%d data endpoints, want 2", len(srv.DataEndpoints))
	}
	kept := testClientKey(t)
	other := testClientKey(t).Public().EndpointID()

	type target struct {
		name string
		ep   *iroh.Endpoint
		alpn string
	}
	targets := []target{
		{"build", srv.Endpoint, ALPNBuild},
		{"admin", srv.Endpoint, ALPNAdmin},
		{"amber-admin", srv.Endpoint, ALPNAmberAdmin},
		{"amber-admin at data endpoint 0", srv.DataEndpoints[0], ALPNAmberAdmin},
		{"amber-admin at data endpoint 1", srv.DataEndpoints[1], ALPNAmberAdmin},
	}
	for _, tg := range targets {
		t.Run(tg.name, func(t *testing.T) {
			t.Parallel()

			// A request in place of the introduction: what a client that
			// does not introduce itself sends first.
			t.Run("a request first", func(t *testing.T) {
				conn, _ := rawDial(t, ctx, tg.ep, tg.alpn)
				stream, err := conn.OpenStreamConn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if tg.alpn == ALPNAmberAdmin {
					err = amberiroh.WriteMsg(stream, amberiroh.Msg{Type: amberiroh.TPull, Name: "no/such-ref"})
				} else {
					err = api.WriteFrame(stream, api.TWatch, api.WatchRequest{RequestID: "nope"})
				}
				if err != nil {
					t.Fatal(err)
				}
				// The stream is left open: the server must not wait for
				// more than it needs to see this is no introduction… it
				// reads Size+1 bytes, so end the stream to let it decide.
				if s, ok := stream.(interface{ CloseWrite() error }); ok {
					_ = s.CloseWrite()
				}
				wantClosed(t, conn, 20*time.Second, "")
				// And it answered nothing on that stream.
				if b, _ := io.ReadAll(stream); len(b) != 0 {
					t.Fatalf("the server answered %d bytes before the introduction", len(b))
				}
			})

			// An introduction made for another server. At a data endpoint
			// "another server" includes the jobs-server's own main
			// endpoint: a shard is introduced for the endpoint it reached.
			for name, named := range map[string]irohkey.EndpointID{
				"for some other server":  other,
				"for the other endpoint": otherEndpoint(srv, tg.ep),
			} {
				t.Run("introduced "+name, func(t *testing.T) {
					conn, ep := rawDial(t, ctx, tg.ep, tg.alpn)
					st, err := conn.OpenStreamSync(ctx)
					if err != nil {
						t.Fatal(err)
					}
					f := introduction.Make(kept, named, ep.ID(), time.Now().Add(introduction.Validity))
					if _, err := st.Write(f[:]); err != nil {
						t.Fatal(err)
					}
					_ = st.CloseWrite()
					wantClosed(t, conn, 20*time.Second, "signature")
				})
			}

			// Introduced for the endpoint it reached: welcome, as a
			// jobs-server, and served.
			t.Run("introduced", func(t *testing.T) {
				conn, ep := rawDial(t, ctx, tg.ep, tg.alpn)
				kind, err := introduction.Send(ctx, conn, kept, ep.ID())
				if err != nil {
					t.Fatalf("introduce: %v", err)
				}
				if kind != introduction.Server {
					t.Fatalf("kind %v, want a jobs-server", kind)
				}
				if tg.alpn == ALPNAmberAdmin {
					pullUnknown(t, ctx, conn)
					return
				}
				stream := openRequest(t, ctx, conn, api.TWatch, api.WatchRequest{RequestID: "no-such-request"})
				rt, _, err := api.ReadFrame(stream)
				if err != nil || rt != api.TError {
					t.Fatalf("watch of an unknown request: frame %q, err %v; want an error frame", rt, err)
				}
			})
		})
	}

	// Nothing at all: the server waits ReadTimeout, not longer, and says
	// so. One ALPN is enough — the wait is the wrapper's, not the ALPN's.
	t.Run("nothing sent", func(t *testing.T) {
		t.Parallel()
		conn, _ := rawDial(t, ctx, srv.Endpoint, ALPNBuild)
		start := time.Now()
		wantClosed(t, conn, introduction.ReadTimeout+10*time.Second, "no introduction within")
		if d := time.Since(start); d < introduction.ReadTimeout-time.Second {
			t.Fatalf("closed after %s, before the %s a client has", d, introduction.ReadTimeout)
		}
	})
}

// otherEndpoint is one of srv's endpoints that is not ep.
func otherEndpoint(srv *Server, ep *iroh.Endpoint) irohkey.EndpointID {
	if ep != srv.Endpoint {
		return srv.Endpoint.ID()
	}
	return srv.DataEndpoints[0].ID()
}

// The runner's ALPNs are served without an introduction, at the main
// endpoint and at a data endpoint (the NATS tunnel: TestNATSTunnel).
func TestRunnerALPNsNeedNoIntroduction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := startServerOpts(t, ctx, Options{DataEndpoints: 1})
	for name, ep := range map[string]*iroh.Endpoint{"main": srv.Endpoint, "data": srv.DataEndpoints[0]} {
		t.Run(name, func(t *testing.T) {
			conn, _ := rawDial(t, ctx, ep, ALPNRunnerAmber)
			pullUnknown(t, ctx, conn)
		})
	}
}

// A peer of 0.36 fails at the dial: none of its ALPNs is served.
func TestOldALPNsFailInTheHandshake(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := startServerOpts(t, ctx, Options{DataEndpoints: 1})
	ep, err := iroh.Bind(ctx, iroh.WithBindAddr(netip.AddrPortFrom(srv.Endpoint.LocalAddr().Addr(), 0)))
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Shutdown(context.Background())
	for _, old := range []string{"jobs-build/1.0", "jobs-admin/1.0", "jobs-amber-admin/1.0", "jobs-runner-nats/4.0", "jobs-runner-amber/1.0"} {
		for name, target := range map[string]*iroh.Endpoint{"main": srv.Endpoint, "data": srv.DataEndpoints[0]} {
			dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
			conn, err := ep.Connect(dctx, netaddr.NewEndpointAddr(target.ID()).WithIP(target.LocalAddr()), old)
			dcancel()
			if err == nil {
				conn.Close()
				t.Errorf("%s at the %s endpoint: the handshake succeeded", old, name)
				continue
			}
			if !strings.Contains(err.Error(), "no application protocol") {
				t.Errorf("%s at the %s endpoint: %v, want TLS's no application protocol", old, name, err)
			}
		}
	}
}
