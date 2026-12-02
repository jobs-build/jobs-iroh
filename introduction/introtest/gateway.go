// Package introtest is test support for the client side of the
// introduction: a stand-in gateway on loopback. It is imported by tests
// only.
//
// A real gateway speaks the client protocol in front of another scheduler.
// The stand-in does the part a client can tell: it reads and verifies every
// connection's introduction, answers 0x02 (or closes with one of the
// refusal codes), names no data ports and no data endpoints of its own, and
// — when given a jobs-server to stand in front of — forwards each stream a
// client opens to that server, byte for byte, over an introduced connection
// of its own. So remote-build, remote-test, watch and logs run through it
// end to end, while every connection the client makes (the extra ones of a
// sharded transfer included) lands on the gateway's one endpoint.
package introtest

import (
	"context"
	"io"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/tmc/go-iroh/iroh"
	irohkey "github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"

	"github.com/jobs-build/jobs-iroh/introduction"
)

// The client ALPNs a gateway serves (frozen contract, as in serve).
var clientALPNs = []string{"jobs-build/2.0", "jobs-admin/2.0", "jobs-amber-admin/2.0"}

// GatewayOptions configures StartGateway.
type GatewayOptions struct {
	// UpstreamID and UpstreamAddr name the jobs-server the gateway stands
	// in front of (endpoint ID, and its direct address). Empty: the gateway
	// forwards nothing — a stream a client opens after its introduction is
	// counted and reset, which is how a test sees that a command "sends
	// nothing".
	UpstreamID   string
	UpstreamAddr string
	// RefuseCode, when not 0, makes the gateway refuse every introduction:
	// the connection is closed with this code and RefuseReason instead of
	// an answer (introduction.CodeNotRegistered and its neighbours).
	RefuseCode   uint64
	RefuseReason string
	// SlowAfter, when not 0, makes the gateway slow from its SlowAfter+1st
	// connection on: those introductions are answered only after
	// SlowAnswer. With SlowAfter 1 the control connection of a transfer is
	// taken at once and its extra connections are not — a shard whose
	// introduction does not come back within the dial's budget.
	SlowAfter  int
	SlowAnswer time.Duration
}

// Gateway is a running stand-in gateway.
type Gateway struct {
	ep   *iroh.Endpoint
	opts GatewayOptions
	key  irohkey.SecretKey // the gateway's own kept key towards its upstream

	mu      sync.Mutex
	clients []irohkey.EndpointID // the kept key of every introduction taken or refused
	conns   map[string]int       // introduced connections by ALPN
	streams int                  // streams clients opened after their introduction
	held    chan struct{}        // non-nil while Hold: introductions wait on it
	refuse  uint64               // current refusal code (0: welcome)
	reason  string
}

// StartGateway runs a stand-in gateway on loopback until the test ends.
func StartGateway(t testing.TB, o GatewayOptions) *Gateway {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ep, err := iroh.Bind(ctx, iroh.WithBindAddr(netip.AddrPortFrom(netip.IPv6Loopback(), 0)))
	if err != nil {
		cancel()
		t.Fatalf("introtest: bind gateway: %v", err)
	}
	key, err := irohkey.GenerateSecretKey()
	if err != nil {
		cancel()
		t.Fatalf("introtest: %v", err)
	}
	g := &Gateway{ep: ep, opts: o, key: key, conns: map[string]int{}, refuse: o.RefuseCode, reason: o.RefuseReason}
	handlers := map[string]iroh.ProtocolHandler{}
	for _, alpn := range clientALPNs {
		handlers[alpn] = iroh.ProtocolHandlerFunc(func(ctx context.Context, conn *iroh.Conn) error {
			g.serve(ctx, conn, alpn)
			return nil
		})
	}
	router, err := iroh.NewRouter(ep, handlers, nil)
	if err != nil {
		cancel()
		t.Fatalf("introtest: gateway router: %v", err)
	}
	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer scancel()
		_ = router.Shutdown(sctx)
		cancel()
	})
	return g
}

// ID is the gateway's endpoint ID: what a person sets JOBS_SERVER to.
func (g *Gateway) ID() string { return g.ep.ID().String() }

// Addr is the gateway's direct address (--addr).
func (g *Gateway) Addr() string { return g.ep.LocalAddr().String() }

// Hold makes the gateway answer no introduction until Release: a server
// that is there and says nothing, which is how a client's bounded first
// dial meets "no answer".
func (g *Gateway) Hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held == nil {
		g.held = make(chan struct{})
	}
}

// Release ends a Hold: introductions are answered again (the ones that
// waited too, if their connection is still there).
func (g *Gateway) Release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held != nil {
		close(g.held)
		g.held = nil
	}
}

// Refuse makes the gateway refuse every introduction from now on with code
// and reason; code 0 makes it welcome them again.
func (g *Gateway) Refuse(code uint64, reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refuse, g.reason = code, reason
}

// Clients returns the kept key of every introduction the gateway verified,
// in the order they came (one for each connection, refused ones included).
func (g *Gateway) Clients() []irohkey.EndpointID {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]irohkey.EndpointID(nil), g.clients...)
}

// Conns returns how many introduced connections came on alpn.
func (g *Gateway) Conns(alpn string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.conns[alpn]
}

// Streams returns how many streams clients opened after their introduction:
// 0 means nothing but introductions was sent.
func (g *Gateway) Streams() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.streams
}

func (g *Gateway) serve(ctx context.Context, conn *iroh.Conn, alpn string) {
	in, err := introduction.Read(ctx, conn, g.ep.ID())
	if err != nil {
		return // refused with code 4 by Read, or gone
	}
	g.mu.Lock()
	g.clients = append(g.clients, in.Client)
	g.conns[alpn]++
	nth := len(g.clients)
	held := g.held
	g.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-ctx.Done():
			return
		case <-conn.Context().Done():
			return
		}
	}
	if g.opts.SlowAfter > 0 && nth > g.opts.SlowAfter {
		select {
		case <-time.After(g.opts.SlowAnswer):
		case <-ctx.Done():
			return
		case <-conn.Context().Done():
			return
		}
	}
	g.mu.Lock()
	refuse, reason := g.refuse, g.reason
	g.mu.Unlock()
	if refuse != 0 {
		in.Refuse(refuse, reason)
		return
	}
	if err := in.Welcome(introduction.Gateway); err != nil {
		return
	}

	// One upstream connection for each client connection, on the same ALPN,
	// dialed when the client first asks for something.
	var up *iroh.Conn
	var upEP *iroh.Endpoint
	var wg sync.WaitGroup
	defer func() {
		// Both connections first: that ends every forwarded stream.
		_ = conn.Close()
		if up != nil {
			_ = up.Close()
			_ = upEP.Shutdown(context.Background())
		}
		wg.Wait()
	}()
	for {
		st, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		g.mu.Lock()
		g.streams++
		g.mu.Unlock()
		if g.opts.UpstreamID == "" {
			st.CancelRead(0)
			st.CancelWrite(0)
			continue
		}
		if up == nil {
			if up, upEP, err = g.dialUpstream(ctx, alpn); err != nil {
				st.CancelRead(0)
				st.CancelWrite(0)
				return
			}
		}
		ust, err := up.OpenStreamSync(ctx)
		if err != nil {
			st.CancelRead(0)
			st.CancelWrite(0)
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			forward(st, ust)
		}()
	}
}

// dialUpstream connects the gateway to its jobs-server as a client would:
// a fresh endpoint, introduced with the gateway's own kept key.
func (g *Gateway) dialUpstream(ctx context.Context, alpn string) (*iroh.Conn, *iroh.Endpoint, error) {
	id, err := irohkey.ParseEndpointID(g.opts.UpstreamID)
	if err != nil {
		return nil, nil, err
	}
	ap, err := netip.ParseAddrPort(g.opts.UpstreamAddr)
	if err != nil {
		return nil, nil, err
	}
	ep, err := iroh.Bind(ctx, iroh.WithBindAddr(netip.AddrPortFrom(netip.IPv6Loopback(), 0)))
	if err != nil {
		return nil, nil, err
	}
	conn, err := ep.Connect(ctx, netaddr.NewEndpointAddr(id, netaddr.IPAddr{Addr: ap}), alpn)
	if err != nil {
		_ = ep.Shutdown(context.Background())
		return nil, nil, err
	}
	if _, err := introduction.Send(ctx, conn, g.key, ep.ID()); err != nil {
		_ = conn.Close()
		_ = ep.Shutdown(context.Background())
		return nil, nil, err
	}
	return conn, ep, nil
}

// forward joins a client's stream and the upstream's: bytes both ways, and
// the end of each direction carried over — a finished side as an end, a
// cancelled one as a cancel, so that a client that stops reading (every
// request/reply stream ends that way) stops the server's side too.
func forward(client, upstream *iroh.Stream) {
	done := make(chan struct{}, 2)
	pipe := func(dst, src *iroh.Stream) {
		defer func() { done <- struct{}{} }()
		if _, err := io.Copy(dst, src); err != nil {
			src.CancelRead(0)
			dst.CancelWrite(0)
			return
		}
		_ = dst.CloseWrite()
	}
	go pipe(upstream, client)
	go pipe(client, upstream)
	<-done
	<-done
}
