package amberclient

import (
	"context"
	"fmt"
	"strings"

	"github.com/tmc/go-iroh/iroh"
	irohkey "github.com/tmc/go-iroh/key"

	"github.com/jobs-build/jobs-iroh/introduction"
)

// DialConn establishes one raw iroh connection on o.ALPN, returning the
// connection together with the endpoint that carries it (the caller owns
// both: close the connection, then shut the endpoint down). It reuses the
// package's dial plumbing — direct addresses or the discovery stack, all
// candidates raced — but speaks no amber protocol at all: it is the seam for
// the OTHER protocols multiplexed on a jobs-server endpoint, e.g. the
// runner's NATS tunnel (jobs-runner-nats/5.0), whose redial loop needs a
// fresh connection per attempt, and the client's framed API.
//
// With o.Key set the connection is introduced before it is returned (the
// client ALPNs); a zero key sends no introduction (the runner's).
func DialConn(ctx context.Context, o Options) (*iroh.Conn, *iroh.Endpoint, error) {
	conn, ep, _, err := DialConnKind(ctx, o)
	return conn, ep, err
}

// DialConnKind is DialConn that also says what the introduction reached: a
// jobs-server or a gateway (the zero Kind when o.Key is zero and no
// introduction was sent).
func DialConnKind(ctx context.Context, o Options) (*iroh.Conn, *iroh.Endpoint, introduction.Kind, error) {
	if o.ALPN == "" {
		return nil, nil, 0, fmt.Errorf("amberclient: DialConn requires an ALPN")
	}
	id, err := irohkey.ParseEndpointID(o.EndpointID)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("amberclient: parse endpoint id: %w", err)
	}
	ep, cands, err := bindAndResolve(ctx, id, o.Addrs, o.BindAddr)
	if err != nil {
		return nil, nil, 0, err
	}
	conn, err := raceConnect(ctx, ep, id, o.ALPN, cands)
	if err != nil {
		_ = ep.Shutdown(context.WithoutCancel(ctx))
		return nil, nil, 0, connectError(id, o.ALPN, err)
	}
	kind, err := introduce(ctx, conn, ep, o.Key)
	if err != nil {
		_ = conn.Close()
		_ = ep.Shutdown(context.WithoutCancel(ctx))
		return nil, nil, 0, fmt.Errorf("amberclient: connect %s: %w", id, err)
	}
	return conn, ep, kind, nil
}

// introduce sends the kept key's introduction on a connection just dialed
// from ep — its first stream, before anything else — and returns what the
// server said it is. A zero key sends none: that is the runner's ALPNs, and
// a stock amber-serve.
func introduce(ctx context.Context, conn *iroh.Conn, ep *iroh.Endpoint, key irohkey.SecretKey) (introduction.Kind, error) {
	if key.IsZero() {
		return 0, nil
	}
	return introduction.Send(ctx, conn, key, ep.ID())
}

// connectError words a failed dial. A peer that does not serve the ALPN
// ends the handshake with TLS's no_application_protocol alert, which says
// nothing to a person: every release that changed what a peer may read of
// another's data raised the ALPN's version, so that alert is how releases
// that do not fit meet. Say so before the raw line.
func connectError(id irohkey.EndpointID, alpn string, err error) error {
	if strings.Contains(err.Error(), "no application protocol") {
		return fmt.Errorf("amberclient: connect %s: the server does not speak %s: it is of another release of jobs-iroh than this client (0.36 and before speak the 1.0 protocols), or no jobs server: %w", id, alpn, err)
	}
	return fmt.Errorf("amberclient: connect %s: %w", id, err)
}
