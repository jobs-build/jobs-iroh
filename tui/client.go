// Package tui is the jobs-client admin TUI over the jobs-admin/2.0 ALPN:
// live build requests (with per-build snapshot watch, node logs, cancel and
// delete), the runner fleet, server stats, and a prefix-filterable ref
// browser. One bubbletea program: a root router model over one model per
// view. Every network exchange runs inside a tea.Cmd goroutine — Update
// never blocks — and a lost server degrades to a status-line error with the
// 2s poll tick doubling as the retry loop.
package tui

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/tmc/go-iroh/iroh"
	irohkey "github.com/tmc/go-iroh/key"

	"github.com/jobs-build/jobs-iroh/amberclient"
	"github.com/jobs-build/jobs-iroh/api"
	"github.com/jobs-build/jobs-iroh/introduction"
)

// alpnAdmin is the server's admin ALPN (frozen contract — serve/ mounts it).
// A local constant like clientcli's, so the TUI does not import the server
// composition for the name. The admin ALPN serves the whole build surface
// too (watch/logs/cancel), so one connection carries every view.
const alpnAdmin = "jobs-admin/2.0"

// ErrGateway is what the admin TUI gives when the server it was pointed at
// turns out to be a gateway: a gateway serves a client's own requests only,
// none of the views here. Nothing but the introduction was sent.
var ErrGateway = errors.New("tui is not served by a gateway")

// client is the TUI's one connection to the server's admin ALPN: lazy dial,
// one stream per request (the api contract; concurrent streams are safe),
// and drop-on-transport-error so the next call redials. It is clientcli's
// apiConn plumbing with reconnect folded in. Every dial and redial is
// introduced with the client's kept key.
type client struct {
	server string
	addrs  []string
	key    irohkey.SecretKey

	// mu also serializes dialing: concurrent cmds needing the connection
	// queue behind the first dialer instead of racing N dials.
	mu   sync.Mutex
	conn *iroh.Conn
	ep   *iroh.Endpoint
	// final is sticky: the server refused this client, or is a gateway.
	// Neither changes by asking again, so no further dial is made — the
	// two-second poll would otherwise knock every two seconds.
	final error
}

func newClient(server string, addrs []string, key irohkey.SecretKey) *client {
	return &client{server: server, addrs: addrs, key: key}
}

// connect returns the live connection, dialing (and introducing) if there
// is none.
func (c *client) connect(ctx context.Context) (*iroh.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return c.conn, nil
	}
	if c.final != nil {
		return nil, c.final
	}
	conn, ep, kind, err := amberclient.DialConnKind(ctx, amberclient.Options{
		EndpointID: c.server,
		Addrs:      c.addrs,
		ALPN:       alpnAdmin,
		Key:        c.key,
	})
	if err != nil {
		if isRefusal(err) {
			c.final = err
		}
		return nil, err
	}
	if kind == introduction.Gateway {
		_ = conn.Close()
		_ = ep.Shutdown(context.Background())
		c.final = ErrGateway
		return nil, ErrGateway
	}
	c.conn, c.ep = conn, ep
	return conn, nil
}

// invalidate drops conn if it is still the current one, so the next call
// redials. Transport errors only — a decoded api.Error frame means the
// server answered and the connection is healthy.
func (c *client) invalidate(conn *iroh.Conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != conn {
		return
	}
	_ = c.conn.Close()
	_ = c.ep.Shutdown(context.Background())
	c.conn, c.ep = nil, nil
}

// close tears down the connection and its endpoint (program exit).
func (c *client) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return
	}
	_ = c.conn.Close()
	_ = c.ep.Shutdown(context.Background())
	c.conn, c.ep = nil, nil
}

// openStream opens one request stream and writes its single request frame.
// ctx cancellation (and only that) unblocks reads via the deadline trick;
// the returned closer disarms it and closes the stream.
func (c *client) openStream(ctx context.Context, t string, body any) (net.Conn, func(), error) {
	conn, err := c.connect(ctx)
	if err != nil {
		return nil, nil, err
	}
	stream, err := conn.OpenStreamConn(ctx)
	if err != nil {
		c.invalidate(conn)
		return nil, nil, fmt.Errorf("open %s stream: %w", t, err)
	}
	stop := context.AfterFunc(ctx, func() { _ = stream.SetDeadline(time.Now()) })
	if err := api.WriteFrame(stream, t, body); err != nil {
		stop()
		amberclient.CloseStream(stream)
		c.invalidate(conn)
		return nil, nil, fmt.Errorf("send %s: %w", t, err)
	}
	closer := func() {
		stop()
		// Full termination (send FIN + receive cancel): the TUI polls over
		// one long-lived connection, and only fully closed streams return
		// MAX_STREAMS credit — Close alone stalls the 101st request.
		amberclient.CloseStream(stream)
	}
	return stream, closer, nil
}

// call is the one-shot request/reply exchange: send t, read exactly one
// frame, decode into reply (nil for bodyless replies like ok).
func (c *client) call(ctx context.Context, t string, body any, wantType string, reply any) error {
	conn, err := c.connect(ctx)
	if err != nil {
		return err
	}
	stream, closer, err := c.openStream(ctx, t, body)
	if err != nil {
		return err
	}
	defer closer()
	rt, rb, err := api.ReadFrame(stream)
	if err != nil {
		c.invalidate(conn)
		return fmt.Errorf("%s: read reply: %w", t, err)
	}
	return decodeReply(rt, rb, wantType, reply)
}

// isServerError reports whether err is an answered api.Error (as opposed to
// a transport failure): the server spoke, so retrying is pointless — these
// must never invalidate the connection either.
func isServerError(err error) bool {
	var se *api.ServerError
	return errors.As(err, &se)
}

// isRefusal reports whether err is (or wraps) a server's refusal of this
// client: the connection closed with one of the introduction's close codes
// and a reason for the person.
func isRefusal(err error) bool {
	_, ok := introduction.AsRefusal(err)
	return ok
}

// isFinal reports whether asking again cannot help: the server answered
// with an error, refused this client, or is a gateway. The retry loops (the
// two-second poll, the build view's watch and log retries) stop on these
// and only on these — a transport failure is retried.
func isFinal(err error) bool {
	return isServerError(err) || isRefusal(err) || errors.Is(err, ErrGateway)
}

// isUnwelcome reports the two ends that close the whole TUI rather than
// one stream: a refusal and a gateway.
func isUnwelcome(err error) bool {
	return err != nil && (isRefusal(err) || errors.Is(err, ErrGateway))
}

// decodeReply maps a reply frame onto the expected type, surfacing server
// api.Error frames as *api.ServerError.
func decodeReply(rt string, body cbor.RawMessage, wantType string, reply any) error {
	if rt == api.TError {
		var e api.Error
		if err := api.DecodeBody(body, &e); err != nil {
			return fmt.Errorf("undecodable server error frame: %w", err)
		}
		return &api.ServerError{Code: e.Code, Text: e.Text}
	}
	if rt != wantType {
		return fmt.Errorf("unexpected reply frame %q (want %q)", rt, wantType)
	}
	if reply == nil {
		return nil
	}
	return api.DecodeBody(body, reply)
}
