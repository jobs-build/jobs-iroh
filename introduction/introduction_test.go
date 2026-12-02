package introduction

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/tmc/go-iroh/iroh"
	irohkey "github.com/tmc/go-iroh/key"
	"github.com/tmc/go-iroh/netaddr"
)

// seedKey is a key whose seed is 32 times b.
func seedKey(b byte) irohkey.SecretKey {
	var seed [irohkey.SeedSize]byte
	for i := range seed {
		seed[i] = b
	}
	return irohkey.NewSecretKey(seed)
}

func idOf(k irohkey.SecretKey) irohkey.EndpointID { return k.Public().EndpointID() }

// The 108 bytes are a wire contract shared with gateways: this vector pins
// them. ed25519 signatures are deterministic, so the frame of a fixed key,
// server, connection and time is fixed. The kept key's seed is 32 × 0x01,
// the server's 32 × 0x02, the connection's 32 × 0x03, and it is good until
// 2026-12-02T12:00:00Z (Unix 1796212800).
const vector = "4a474931" + // "JGI1"
	"8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c" + // the kept key's endpoint ID
	"000000006b100840" + // good until
	"8842cb67cf0cba3bb93b96f0875c905dc46888a21272457d478e611bc50cb77d" + // the signature
	"fc04cb1d6ad14376c0ea982d2c555cc97d6a3d305f5bce3579e44850cac56e07"

func TestVector(t *testing.T) {
	kept, server, conn := seedKey(1), idOf(seedKey(2)), idOf(seedKey(3))
	until := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	if until.Unix() != 1796212800 {
		t.Fatalf("until = %d", until.Unix())
	}
	frame := Make(kept, server, conn, until)
	if got := hex.EncodeToString(frame[:]); got != vector {
		t.Fatalf("introduction frame changed — this is a wire contract:\n got %s\nwant %s", got, vector)
	}

	// The layout, spelled out without this package's own offsets.
	if len(frame) != 108 || string(frame[:4]) != "JGI1" {
		t.Fatalf("frame head: %d bytes, %q", len(frame), frame[:4])
	}
	pub := seedKey(1).Ed25519().Public().(ed25519.PublicKey)
	if !bytes.Equal(frame[4:36], pub) {
		t.Fatal("bytes 4..36 are not the kept key's public key")
	}
	if got := binary.BigEndian.Uint64(frame[36:44]); got != 1796212800 {
		t.Fatalf("good until = %d", got)
	}
	// The signed message, built by hand: 28 bytes of context, the server's
	// ID, the connection's ID, good-until.
	msg := []byte("jobs-gateway introduction v1")
	if len(msg) != 28 {
		t.Fatalf("context is %d bytes", len(msg))
	}
	sb, cb := server.Bytes(), conn.Bytes()
	msg = append(msg, sb[:]...)
	msg = append(msg, cb[:]...)
	msg = append(msg, frame[36:44]...)
	if !ed25519.Verify(pub, msg, frame[44:]) {
		t.Fatal("the signature is not over context ‖ server ‖ connection ‖ good-until")
	}
	if want := ed25519.Sign(seedKey(1).Ed25519(), msg); !bytes.Equal(frame[44:], want) {
		t.Fatal("the signature is not the plain ed25519 signature of the message")
	}

	got, err := Verify(frame[:], server, conn, until.Add(-Validity))
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got != idOf(kept) {
		t.Fatalf("Verify returned %s, want the kept key %s", got, idOf(kept))
	}
}

func TestVerifyRefuses(t *testing.T) {
	kept, server, conn := seedKey(1), idOf(seedKey(2)), idOf(seedKey(3))
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	good := Make(kept, server, conn, now.Add(Validity))
	if _, err := Verify(good[:], server, conn, now); err != nil {
		t.Fatalf("good introduction refused: %v", err)
	}

	flip := func(i int) []byte {
		f := good
		f[i] ^= 1
		return f[:]
	}
	otherKey := good
	ok := seedKey(9).Public().Bytes()
	copy(otherKey[4:36], ok[:])

	cases := []struct {
		name         string
		frame        []byte
		server, conn irohkey.EndpointID
		now          time.Time
		want         string
	}{
		{"another connection", good[:], server, idOf(seedKey(4)), now, "signature"},
		{"another server", good[:], idOf(seedKey(5)), conn, now, "signature"},
		{"another key named", otherKey[:], server, conn, now, "signature"},
		{"signed by another key", func() []byte {
			f := Make(seedKey(9), server, conn, now.Add(Validity))
			copy(f[4:36], good[4:36])
			return f[:]
		}(), server, conn, now, "signature"},
		{"good-until changed", flip(43), server, conn, now, "signature"},
		{"signature changed", flip(107), server, conn, now, "signature"},
		{"magic", flip(0), server, conn, now, "does not start with an introduction"},
		{"short", good[:107], server, conn, now, "108 bytes"},
		{"long", append(good[:], 0), server, conn, now, "108 bytes"},
		{"empty", nil, server, conn, now, "108 bytes"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Verify(tc.frame, tc.server, tc.conn, tc.now)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Verify = %v, want an error naming %q", err, tc.want)
			}
		})
	}
}

func TestVerifyTime(t *testing.T) {
	kept, server, conn := seedKey(1), idOf(seedKey(2)), idOf(seedKey(3))
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	at := func(until time.Time) error {
		f := Make(kept, server, conn, until)
		_, err := Verify(f[:], server, conn, now)
		return err
	}
	for _, d := range []time.Duration{Validity, time.Second, 0, -time.Minute, -MaxPast, MaxAhead} {
		if err := at(now.Add(d)); err != nil {
			t.Errorf("good until now%+v refused: %v", d, err)
		}
	}
	// An end that passed: both times are in the reason.
	err := at(now.Add(-MaxPast - time.Second))
	if err == nil {
		t.Fatal("an introduction that ended more than two minutes ago was taken")
	}
	for _, want := range []string{"2026-12-02T11:57:59Z", "2026-12-02T12:00:00Z", "clock"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("reason %q does not give %q", err, want)
		}
	}
	// An end too far ahead.
	err = at(now.Add(MaxAhead + time.Second))
	if err == nil {
		t.Fatal("an introduction good for more than a day was taken")
	}
	for _, want := range []string{"2026-12-03T12:00:01Z", "2026-12-02T12:00:00Z", "clock"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("reason %q does not give %q", err, want)
		}
	}
	// No time at all.
	f := Make(kept, server, conn, now)
	binary.BigEndian.PutUint64(f[36:44], 1<<63)
	sig := kept.Sign(signed(server, conn, f[36:44])).Bytes()
	copy(f[44:], sig[:])
	if _, err := Verify(f[:], server, conn, now); err == nil {
		t.Fatal("good until 2^63 was taken")
	}
}

// --- over a real connection, on loopback ---

const testALPN = "introduction-test/1"

// pair binds a server endpoint whose handler is h and returns a function
// that dials it from a fresh endpoint, as a client does.
func pair(t *testing.T, h func(ctx context.Context, conn *iroh.Conn) error) (server *iroh.Endpoint, dial func() (*iroh.Conn, *iroh.Endpoint)) {
	t.Helper()
	ctx := t.Context()
	lo := iroh.WithBindAddr(netip.AddrPortFrom(netip.IPv6Loopback(), 0))
	sep, err := iroh.Bind(ctx, lo)
	if err != nil {
		t.Fatalf("bind server: %v", err)
	}
	router, err := iroh.NewRouter(sep, map[string]iroh.ProtocolHandler{testALPN: iroh.ProtocolHandlerFunc(h)}, nil)
	if err != nil {
		t.Fatalf("router: %v", err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = router.Shutdown(sctx)
	})
	return sep, func() (*iroh.Conn, *iroh.Endpoint) {
		t.Helper()
		cep, err := iroh.Bind(ctx, lo)
		if err != nil {
			t.Fatalf("bind client: %v", err)
		}
		t.Cleanup(func() { _ = cep.Shutdown(context.Background()) })
		addr := netaddr.NewEndpointAddr(sep.ID(), netaddr.IPAddr{Addr: netip.MustParseAddrPort(sep.LocalAddr().String())})
		conn, err := cep.Connect(ctx, addr, testALPN)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn, cep
	}
}

// served is what a handler saw of one connection.
type served struct {
	client irohkey.EndpointID
	err    error
}

// acceptHandler runs read (with the given timeout) on every connection,
// answers kind, reports what it saw, and keeps the connection until the
// client closes it.
func acceptHandler(sep **iroh.Endpoint, kind Kind, timeout time.Duration, now func() time.Time, out chan<- served) func(context.Context, *iroh.Conn) error {
	return func(ctx context.Context, conn *iroh.Conn) error {
		in, err := read(ctx, conn, (*sep).ID(), timeout, now)
		if err != nil {
			out <- served{err: err}
			return nil
		}
		err = in.Welcome(kind)
		out <- served{client: in.Client, err: err}
		<-conn.Context().Done()
		return nil
	}
}

func TestSendAccept(t *testing.T) {
	for _, kind := range []Kind{Server, Gateway} {
		t.Run(kind.String(), func(t *testing.T) {
			out := make(chan served, 1)
			var sep *iroh.Endpoint
			var dial func() (*iroh.Conn, *iroh.Endpoint)
			sep, dial = pair(t, acceptHandler(&sep, kind, ReadTimeout, time.Now, out))
			conn, cep := dial()
			kept := seedKey(7)
			got, err := Send(t.Context(), conn, kept, cep.ID())
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			if got != kind {
				t.Fatalf("kind = %v, want %v", got, kind)
			}
			s := <-out
			if s.err != nil || s.client != idOf(kept) {
				t.Fatalf("server saw client %s, err %v; want %s", s.client, s.err, idOf(kept))
			}
			// The connection serves after the introduction: a second
			// stream opens and the first gave its credit back.
			st, err := conn.OpenStreamSync(t.Context())
			if err != nil {
				t.Fatalf("stream after the introduction: %v", err)
			}
			st.CancelWrite(0)
			st.CancelRead(0)
		})
	}
}

// wantRefused asserts that err carries a refusal with code and a reason
// that holds want.
func wantRefused(t *testing.T, err error, code uint64, want string) {
	t.Helper()
	r, ok := AsRefusal(err)
	if !ok {
		t.Fatalf("error %v is no refusal", err)
	}
	if r.Code != code || !strings.Contains(r.Reason, want) {
		t.Fatalf("refusal = code %d %q, want code %d and %q", r.Code, r.Reason, code, want)
	}
}

// closeReason waits for the server to close conn and returns the error the
// client sees on it.
func closeReason(t *testing.T, conn *iroh.Conn) error {
	t.Helper()
	select {
	case <-conn.Context().Done():
		return context.Cause(conn.Context())
	case <-time.After(20 * time.Second):
		t.Fatal("the server did not close the connection")
		return nil
	}
}

func TestRefusedOverTheWire(t *testing.T) {
	kept := seedKey(7)
	// write sends raw bytes on the first stream and ends it.
	write := func(b []byte) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
		return func(t *testing.T, conn *iroh.Conn, _ *iroh.Endpoint) {
			st, err := conn.OpenStreamSync(t.Context())
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if _, err := st.Write(b); err != nil {
				t.Fatalf("write: %v", err)
			}
			_ = st.CloseWrite()
		}
	}
	cases := []struct {
		name string
		now  func() time.Time
		do   func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint)
		want string
	}{
		{"nothing sent", time.Now, func(*testing.T, *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(*testing.T, *iroh.Conn, *iroh.Endpoint) {}
		}, "no introduction within"},
		{"a stream with nothing on it", time.Now, func(*testing.T, *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return write(nil)
		}, "ended after 0 bytes"},
		{"a short frame", time.Now, func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(t *testing.T, conn *iroh.Conn, cep *iroh.Endpoint) {
				f := Make(kept, sep.ID(), cep.ID(), time.Now().Add(Validity))
				write(f[:Size-1])(t, conn, cep)
			}
		}, "ended after 107 bytes"},
		{"a long frame", time.Now, func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(t *testing.T, conn *iroh.Conn, cep *iroh.Endpoint) {
				f := Make(kept, sep.ID(), cep.ID(), time.Now().Add(Validity))
				write(append(f[:], 0))(t, conn, cep)
			}
		}, "more than an introduction"},
		{"a frame and no end", time.Now, func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(t *testing.T, conn *iroh.Conn, cep *iroh.Endpoint) {
				f := Make(kept, sep.ID(), cep.ID(), time.Now().Add(Validity))
				st, err := conn.OpenStreamSync(t.Context())
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				if _, err := st.Write(f[:]); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
		}, "not ended"},
		{"something else", time.Now, func(*testing.T, *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return write(bytes.Repeat([]byte("x"), Size))
		}, "does not start with an introduction"},
		{"for another server", time.Now, func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(t *testing.T, conn *iroh.Conn, cep *iroh.Endpoint) {
				f := Make(kept, idOf(seedKey(5)), cep.ID(), time.Now().Add(Validity))
				write(f[:])(t, conn, cep)
			}
		}, "signature"},
		{"for another connection", time.Now, func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(t *testing.T, conn *iroh.Conn, cep *iroh.Endpoint) {
				f := Make(kept, sep.ID(), idOf(seedKey(6)), time.Now().Add(Validity))
				write(f[:])(t, conn, cep)
			}
		}, "signature"},
		{"a clock that is off", func() time.Time { return time.Now().Add(time.Hour) }, func(t *testing.T, sep *iroh.Endpoint) func(*testing.T, *iroh.Conn, *iroh.Endpoint) {
			return func(t *testing.T, conn *iroh.Conn, cep *iroh.Endpoint) {
				f := Make(kept, sep.ID(), cep.ID(), time.Now().Add(Validity))
				write(f[:])(t, conn, cep)
			}
		}, "clock"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out := make(chan served, 1)
			var sep *iroh.Endpoint
			var dial func() (*iroh.Conn, *iroh.Endpoint)
			sep, dial = pair(t, acceptHandler(&sep, Server, 2*time.Second, tc.now, out))
			conn, cep := dial()
			tc.do(t, sep)(t, conn, cep)
			wantRefused(t, closeReason(t, conn), CodeBadIntroduction, tc.want)
			s := <-out
			wantRefused(t, s.err, CodeBadIntroduction, tc.want)
			// Nothing is served on it: a further stream fails with the
			// refusal too.
			if _, err := conn.OpenStreamSync(t.Context()); err == nil {
				t.Fatal("a stream opened on a refused connection")
			} else {
				wantRefused(t, err, CodeBadIntroduction, tc.want)
			}
		})
	}
}

// Send against a clock that is off: the client's own Send returns the
// refusal, with the reason as the server gave it.
func TestSendRefused(t *testing.T) {
	out := make(chan served, 1)
	var sep *iroh.Endpoint
	var dial func() (*iroh.Conn, *iroh.Endpoint)
	sep, dial = pair(t, acceptHandler(&sep, Server, ReadTimeout, func() time.Time { return time.Now().Add(-48 * time.Hour) }, out))
	conn, cep := dial()
	_, err := Send(t.Context(), conn, seedKey(7), cep.ID())
	wantRefused(t, err, CodeBadIntroduction, "more than a day ahead")
	if got := err.Error(); !strings.Contains(got, "more than a day ahead") {
		t.Fatalf("the error text %q lost the reason", got)
	}
}

// A gateway's refusals: the connection is closed with code 1, 2 or 3 and
// a reason in place of the answer, and Send hands both on.
func TestGatewayRefusals(t *testing.T) {
	for code, reason := range map[uint64]string{
		CodeNotRegistered: "key 8a88… is not registered: add it at https://example.test/keys",
		CodeNotAllowed:    "ada may not build here",
		CodeUnavailable:   "the directory did not answer; try again later",
	} {
		var sep *iroh.Endpoint
		var dial func() (*iroh.Conn, *iroh.Endpoint)
		sep, dial = pair(t, func(ctx context.Context, conn *iroh.Conn) error {
			in, err := Read(ctx, conn, sep.ID())
			if err != nil {
				return nil
			}
			in.Refuse(code, reason)
			return nil
		})
		conn, cep := dial()
		_, err := Send(t.Context(), conn, seedKey(1), cep.ID())
		wantRefused(t, err, code, reason)
		r, _ := AsRefusal(err)
		if r.Reason != reason {
			t.Fatalf("reason %q, want it verbatim: %q", r.Reason, reason)
		}
		if got, want := r.Error(), "the server refused this client: "+reason; got != want {
			t.Fatalf("Refusal.Error() = %q, want %q", got, want)
		}
	}
}

// A connection the client drops before introducing itself (the losers of a
// dial race) is no refusal.
func TestDroppedBeforeIntroduction(t *testing.T) {
	out := make(chan served, 1)
	var sep *iroh.Endpoint
	var dial func() (*iroh.Conn, *iroh.Endpoint)
	sep, dial = pair(t, acceptHandler(&sep, Server, ReadTimeout, time.Now, out))
	conn, _ := dial()
	_ = conn.Close()
	select {
	case s := <-out:
		if !errors.Is(s.err, ErrNoIntroduction) {
			t.Fatalf("server saw %v, want ErrNoIntroduction", s.err)
		}
		if _, refused := AsRefusal(s.err); refused {
			t.Fatal("a dropped connection counts as refused")
		}
	case <-time.After(ReadTimeout + 5*time.Second):
		t.Fatal("the server did not notice the closed connection")
	}
}

// An answer that is neither kind is an error, not a welcome.
func TestSendUnknownKind(t *testing.T) {
	out := make(chan served, 1)
	var sep *iroh.Endpoint
	var dial func() (*iroh.Conn, *iroh.Endpoint)
	sep, dial = pair(t, acceptHandler(&sep, Kind(0x03), ReadTimeout, time.Now, out))
	conn, cep := dial()
	if _, err := Send(t.Context(), conn, seedKey(7), cep.ID()); err == nil || !strings.Contains(err.Error(), "0x03") {
		t.Fatalf("Send = %v, want an error naming the byte", err)
	}
}

// A server that never answers does not hold a client beyond its context.
func TestSendBounded(t *testing.T) {
	_, dial := pair(t, func(ctx context.Context, conn *iroh.Conn) error {
		<-conn.Context().Done()
		return nil
	})
	conn, cep := dial()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := Send(ctx, conn, seedKey(7), cep.ID())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send = %v, want the context's deadline", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Send took %v", d)
	}
}
