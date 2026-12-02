// Package introduction is how a jobs-iroh client says who it is on a
// connection of a client ALPN (jobs-build/2.0, jobs-admin/2.0,
// jobs-amber-admin/2.0).
//
// A client keeps one ed25519 key (client.key in its data directory, see
// LoadOrCreateKey) but binds every endpoint with a fresh key: a relay keeps
// one session for an endpoint ID, so two endpoints with one key stall each
// other. The kept key therefore binds nothing; it SIGNS, once for each
// connection. The first stream a client opens on a connection carries one
// frame and nothing else — the introduction — and the server answers one
// byte on that stream: what kind of server it is.
//
// The frame is a WIRE CONTRACT shared with gateways (programs that speak
// the client protocol in front of another scheduler and serve people by
// their registered key). Do not change a byte of it:
//
//	 4  "JGI1"
//	32  the kept key's endpoint ID
//	 8  good until: Unix seconds, big-endian
//	64  ed25519 signature by the kept key
//
// The signature is over, in this order: the 28 bytes "jobs-gateway
// introduction v1", the server's endpoint ID (32), the connection's own
// endpoint ID (32: the fresh key's), and good-until (8). "The server" is the
// endpoint the connection reached — for a shard on a data endpoint that is
// the data endpoint's ID — so an introduction cannot be replayed on another
// connection or at another server.
//
// The answer is one byte: 0x01 for a jobs-server, 0x02 for a gateway. A
// connection the server does not take is closed instead, with one of the
// application close codes below and a reason in words, which the client
// prints verbatim (Refusal).
package introduction

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/tmc/go-iroh/iroh"
	irohkey "github.com/tmc/go-iroh/key"
)

// Size is the length of an introduction frame.
const Size = 108

const (
	magic       = "JGI1"
	signContext = "jobs-gateway introduction v1"

	offID    = len(magic)
	offUntil = offID + irohkey.PublicKeySize
	offSig   = offUntil + 8
)

// Timing. A client signs for Validity; a server takes an introduction whose
// end is no more than MaxPast behind its own clock (so a client whose clock
// runs a little slow still gets in) and no more than MaxAhead in front of it.
const (
	Validity = 10 * time.Minute
	MaxPast  = 2 * time.Minute
	MaxAhead = 24 * time.Hour

	// ReadTimeout bounds how long a server waits for a connection's
	// introduction.
	ReadTimeout = 10 * time.Second
	// answerTimeout bounds how long a client waits for the server's byte
	// when its context carries no deadline of its own. A gateway may have
	// to ask somebody whose key this is, so it is longer than ReadTimeout.
	answerTimeout = 30 * time.Second
)

// Kind is the server's one-byte answer: what the client has reached.
type Kind byte

const (
	// Server is jobs-iroh's own jobs-server: it serves every command.
	Server Kind = 0x01
	// Gateway serves a client's own requests only (submit, watch, logs,
	// cancel; push, pull, attach).
	Gateway Kind = 0x02
)

func (k Kind) String() string {
	switch k {
	case Server:
		return "jobs-server"
	case Gateway:
		return "gateway"
	case 0:
		return "none"
	}
	return fmt.Sprintf("kind(%#02x)", byte(k))
}

// The application close codes of a connection a server does not take.
const (
	// CodeNotRegistered: the key is not registered (gateway).
	CodeNotRegistered uint64 = 1
	// CodeNotAllowed: the key's owner may not use this (gateway).
	CodeNotAllowed uint64 = 2
	// CodeUnavailable: the gateway could not find out whose key it is; try
	// again later.
	CodeUnavailable uint64 = 3
	// CodeBadIntroduction: no introduction, or a wrong one. The reason says
	// what; for a clock that is off it gives both times.
	CodeBadIntroduction uint64 = 4
)

// signed is the message the kept key signs.
func signed(server, conn irohkey.EndpointID, until []byte) []byte {
	msg := make([]byte, 0, len(signContext)+2*irohkey.PublicKeySize+8)
	msg = append(msg, signContext...)
	sb, cb := server.Bytes(), conn.Bytes()
	msg = append(msg, sb[:]...)
	msg = append(msg, cb[:]...)
	return append(msg, until...)
}

// Make builds the introduction of the connection whose own endpoint ID is
// conn, to the endpoint server, signed by key and good until goodUntil.
func Make(key irohkey.SecretKey, server, conn irohkey.EndpointID, goodUntil time.Time) [Size]byte {
	var f [Size]byte
	copy(f[:offID], magic)
	id := key.Public().Bytes()
	copy(f[offID:offUntil], id[:])
	binary.BigEndian.PutUint64(f[offUntil:offSig], uint64(goodUntil.Unix()))
	sig := key.Sign(signed(server, conn, f[offUntil:offSig])).Bytes()
	copy(f[offSig:], sig[:])
	return f
}

// Verify checks an introduction read from a connection whose peer QUIC
// proved to be conn, at the endpoint server, at the time now. It returns the
// kept key's endpoint ID. The error of a wrong introduction is worded for
// the client: it is the close reason.
func Verify(frame []byte, server, conn irohkey.EndpointID, now time.Time) (irohkey.EndpointID, error) {
	if len(frame) != Size {
		return irohkey.EndpointID{}, fmt.Errorf("an introduction is %d bytes, this one %d", Size, len(frame))
	}
	if string(frame[:offID]) != magic {
		return irohkey.EndpointID{}, fmt.Errorf("the first stream does not start with an introduction (%q)", magic)
	}
	// crypto/ed25519 directly: the frame's key is checked as the 32 bytes
	// it is, by the standard verification, whatever the peer's library.
	pub := ed25519.PublicKey(frame[offID:offUntil])
	if !ed25519.Verify(pub, signed(server, conn, frame[offUntil:offSig]), frame[offSig:]) {
		return irohkey.EndpointID{}, errors.New("the introduction's signature does not verify: it has to be signed by the client's key for this server and this connection")
	}
	client, err := irohkey.EndpointIDFromSlice(frame[offID:offUntil])
	if err != nil {
		return irohkey.EndpointID{}, fmt.Errorf("the introduction's key is no ed25519 key: %v", err)
	}
	until := binary.BigEndian.Uint64(frame[offUntil:offSig])
	if until > math.MaxInt64/2 {
		return irohkey.EndpointID{}, fmt.Errorf("the introduction is good until second %d, which is no time", until)
	}
	end := time.Unix(int64(until), 0)
	switch {
	case now.After(end.Add(MaxPast)):
		return irohkey.EndpointID{}, fmt.Errorf("the introduction ended at %s and it is %s here: the client's clock or the server's is off",
			end.UTC().Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	case end.After(now.Add(MaxAhead)):
		return irohkey.EndpointID{}, fmt.Errorf("the introduction is good until %s, more than a day ahead of %s here: the client's clock or the server's is off",
			end.UTC().Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	}
	return client, nil
}

// Refusal is a connection the server closed instead of serving it: one of
// the close codes above and the server's reason, which is for the person at
// the client and is printed as it is. Trying again does not help.
type Refusal struct {
	Code   uint64
	Reason string
}

func (r *Refusal) Error() string { return "the server refused this client: " + r.Reason }

// AsRefusal finds a refusal anywhere in err's chain: a connection closed by
// the peer with one of the close codes of this package.
func AsRefusal(err error) (*Refusal, bool) {
	var r *Refusal
	if errors.As(err, &r) {
		return r, true
	}
	ae, ok := iroh.AsApplicationError(err)
	if !ok || !ae.Remote || ae.Code < CodeNotRegistered || ae.Code > CodeBadIntroduction {
		return nil, false
	}
	reason := ae.Reason
	if reason == "" {
		switch ae.Code {
		case CodeNotRegistered:
			reason = "this client's key is not registered"
		case CodeNotAllowed:
			reason = "this client's key may not use the server"
		case CodeUnavailable:
			reason = "the server could not find out whose key this is; try again later"
		default:
			reason = "the server did not take this client's introduction"
		}
	}
	return &Refusal{Code: ae.Code, Reason: reason}, true
}

// Send introduces conn — a connection this client dialed from the endpoint
// whose ID is self — with the kept key, and returns what the server said it
// is. It opens the connection's first stream, so it has to run before
// anything else is sent. A refusal comes back as an error AsRefusal finds.
func Send(ctx context.Context, conn *iroh.Conn, key irohkey.SecretKey, self irohkey.EndpointID) (Kind, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, answerTimeout)
		defer cancel()
	}
	st, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return 0, fmt.Errorf("introduction: open stream: %w", err)
	}
	// Cancellation by deadline, as every stream of this client: the reads
	// and writes below take no context.
	stop := context.AfterFunc(ctx, func() { _ = st.SetDeadline(time.Now()) })
	defer stop()
	fail := func(what string, err error) (Kind, error) {
		st.CancelWrite(0)
		st.CancelRead(0)
		if cerr := context.Cause(ctx); cerr != nil {
			if _, refused := AsRefusal(err); !refused {
				err = cerr
			}
		}
		return 0, fmt.Errorf("introduction: %s: %w", what, err)
	}

	frame := Make(key, conn.RemoteID(), self, time.Now().Add(Validity))
	if _, err := st.Write(frame[:]); err != nil {
		return fail("send", err)
	}
	// One frame and nothing else: the stream's send side ends here.
	if err := st.CloseWrite(); err != nil {
		return fail("send", err)
	}
	var b [1]byte
	if _, err := io.ReadFull(st, b[:]); err != nil {
		return fail("the server's answer", err)
	}
	kind := Kind(b[0])
	if kind != Server && kind != Gateway {
		st.CancelRead(0)
		return 0, fmt.Errorf("introduction: the server answered %#02x, which is neither a jobs-server (0x01) nor a gateway (0x02)", b[0])
	}
	// The server ends the stream after its byte. Read that end so that the
	// stream is fully ended on both sides and gives its credit back; the
	// end comes with the byte, so this does not wait. A server that sends
	// more broke the contract.
	if n, err := st.Read(b[:]); n > 0 {
		st.CancelRead(0)
		return 0, errors.New("introduction: the server answered more than one byte")
	} else if err != io.EOF {
		if _, refused := AsRefusal(err); refused {
			return 0, fmt.Errorf("introduction: %w", err)
		}
		st.CancelRead(0)
	}
	return kind, nil
}

// ErrNoIntroduction is the error of a connection that went away before it
// introduced itself: closed by the client, or cut by a shutdown. It is no
// refusal. A client races its candidate addresses and introduces only the
// winner; the connections it drops end like this.
var ErrNoIntroduction = errors.New("introduction: the connection ended before its introduction")

// Incoming is a verified introduction that waits for the server's answer:
// Welcome or Refuse, exactly one of them.
type Incoming struct {
	// Client is the kept key's endpoint ID.
	Client irohkey.EndpointID

	conn *iroh.Conn
	st   *iroh.Stream
}

// Read reads and verifies the introduction of conn, a connection accepted at
// the endpoint whose ID is self: the first stream, Size bytes and the
// stream's end, within ReadTimeout. A connection that sends none, or
// anything else, is closed with CodeBadIntroduction and the returned error
// says why; one that went away first gives ErrNoIntroduction. Nothing of
// the connection may be served before Read returned an Incoming and Welcome
// was called on it.
func Read(ctx context.Context, conn *iroh.Conn, self irohkey.EndpointID) (*Incoming, error) {
	return read(ctx, conn, self, ReadTimeout, time.Now)
}

func read(ctx context.Context, conn *iroh.Conn, self irohkey.EndpointID, timeout time.Duration, now func() time.Time) (*Incoming, error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	refuse := func(reason string) (*Incoming, error) {
		_ = conn.CloseWithError(CodeBadIntroduction, reason)
		return nil, &Refusal{Code: CodeBadIntroduction, Reason: reason}
	}
	// gone tells a connection that ended by itself from one that sent
	// nothing in time.
	gone := func(err error) (*Incoming, error, bool) {
		if ctx.Err() != nil || conn.Context().Err() != nil {
			return nil, fmt.Errorf("%w: %v", ErrNoIntroduction, err), true
		}
		return nil, nil, false
	}

	st, err := conn.AcceptStream(rctx)
	if err != nil {
		if in, gerr, ok := gone(err); ok {
			return in, gerr
		}
		return refuse(fmt.Sprintf("no introduction within %s: a client of jobs-iroh 0.37 or later introduces itself on the first stream of every connection", timeout))
	}
	if dl, ok := rctx.Deadline(); ok {
		_ = st.SetReadDeadline(dl)
	}
	// Size bytes and the end of the stream: one byte more than a frame is
	// asked for, so that a longer one shows.
	var buf [Size + 1]byte
	n, err := io.ReadFull(st, buf[:])
	switch {
	case err == nil:
		st.CancelRead(0)
		return refuse(fmt.Sprintf("the first stream carries more than an introduction (%d bytes and nothing else)", Size))
	case errors.Is(err, io.ErrUnexpectedEOF) && n == Size:
		// exactly one frame, and the stream's end
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
		return refuse(fmt.Sprintf("the first stream ended after %d bytes: an introduction is %d", n, Size))
	default:
		st.CancelRead(0)
		if in, gerr, ok := gone(err); ok {
			return in, gerr
		}
		if n >= Size {
			return refuse("the first stream was not ended after the introduction")
		}
		return refuse(fmt.Sprintf("no introduction within %s (%d of %d bytes came)", timeout, n, Size))
	}
	client, err := Verify(buf[:Size], self, conn.RemoteID(), now())
	if err != nil {
		return refuse(err.Error())
	}
	return &Incoming{Client: client, conn: conn, st: st}, nil
}

// Welcome answers the introduction with the server's kind and ends the
// stream. The connection may be served from here on.
func (in *Incoming) Welcome(kind Kind) error {
	_ = in.st.SetWriteDeadline(time.Now().Add(ReadTimeout))
	if _, err := in.st.Write([]byte{byte(kind)}); err != nil {
		in.st.CancelWrite(0)
		return fmt.Errorf("introduction: answer: %w", err)
	}
	if err := in.st.CloseWrite(); err != nil {
		return fmt.Errorf("introduction: answer: %w", err)
	}
	return nil
}

// Refuse closes the connection with code and a reason in words, which the
// client prints as it is.
func (in *Incoming) Refuse(code uint64, reason string) {
	_ = in.conn.CloseWithError(code, reason)
}

// Accept is what a server that serves whoever comes does with a new
// connection: Read, then Welcome with its kind. It returns the kept key's
// endpoint ID, for the log.
func Accept(ctx context.Context, conn *iroh.Conn, self irohkey.EndpointID, kind Kind) (irohkey.EndpointID, error) {
	in, err := Read(ctx, conn, self)
	if err != nil {
		return irohkey.EndpointID{}, err
	}
	if err := in.Welcome(kind); err != nil {
		return irohkey.EndpointID{}, err
	}
	return in.Client, nil
}
