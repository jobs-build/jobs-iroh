package tui

// The TUI's connection as a 0.37 client: every dial and redial introduced
// with the kept key, and the two answers that end the TUI instead of being
// retried — a refusal of this client, and a gateway.

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	irohkey "github.com/tmc/go-iroh/key"

	"github.com/jobs-build/jobs-iroh/api"
	"github.com/jobs-build/jobs-iroh/introduction"
	"github.com/jobs-build/jobs-iroh/introduction/introtest"
	"github.com/jobs-build/jobs-iroh/serve"
)

func keptKey(t *testing.T) irohkey.SecretKey {
	t.Helper()
	sk, err := irohkey.GenerateSecretKey()
	if err != nil {
		t.Fatal(err)
	}
	return sk
}

func startJobsServer(t *testing.T, ctx context.Context, opts serve.Options) *serve.Server {
	t.Helper()
	ready := make(chan *serve.Server, 1)
	done := make(chan error, 1)
	srvCtx, stop := context.WithCancel(ctx)
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("server run: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("server did not shut down")
		}
	})
	opts.DataDir = t.TempDir()
	opts.BindAddr = netip.AddrPortFrom(netip.IPv6Loopback(), 0)
	opts.Ready = func(s *serve.Server) { ready <- s }
	go func() { done <- serve.Run(srvCtx, opts) }()
	select {
	case srv := <-ready:
		return srv
	case <-time.After(30 * time.Second):
		t.Fatal("server not ready")
		return nil
	}
}

// A TUI client whose connection is dropped redials on its next exchange,
// and the new connection is introduced like the first.
func TestClientRedialsIntroduced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	logger, log := introtest.NewLog()
	srv := startJobsServer(t, ctx, serve.Options{Logger: logger})
	kept := keptKey(t)
	c := newClient(srv.Endpoint.ID().String(), []string{srv.Endpoint.LocalAddr().String()}, kept)
	defer c.close()

	requests := func() error {
		var r api.RequestsReply
		return c.call(ctx, api.TRequests, nil, api.TRequestsReply, &r)
	}
	if err := requests(); err != nil {
		t.Fatalf("first exchange: %v", err)
	}
	// And the stats frame, which only the admin ALPN serves.
	var st api.StatsReply
	if err := c.call(ctx, api.TStats, nil, api.TStatsReply, &st); err != nil {
		t.Fatalf("stats: %v", err)
	}

	// The connection goes away under the client (a server restart, a
	// link drop): the exchange that meets it fails, and is not final.
	c.mu.Lock()
	dropped := c.conn
	_ = dropped.CloseWithError(0, "dropped by the test")
	c.mu.Unlock()
	err := requests()
	if err == nil {
		t.Fatal("an exchange on a dropped connection succeeded")
	}
	if isFinal(err) {
		t.Fatalf("a dropped connection is final (%v): the poll would stop retrying", err)
	}
	// The poll's next tick: a fresh connection, introduced again.
	if err := requests(); err != nil {
		t.Fatalf("exchange after the redial: %v", err)
	}
	c.mu.Lock()
	redialed := c.conn != nil && c.conn != dropped
	c.mu.Unlock()
	if !redialed {
		t.Fatal("the client did not redial")
	}
	conns := log.Records(map[string]string{"msg": "connected", "service": "admin"})
	if len(conns) != 2 {
		t.Fatalf("the server took %d admin connections, want 2", len(conns))
	}
	for _, rec := range conns {
		if rec["client"] != kept.Public().String() {
			t.Fatalf("a connection was introduced as %v, want the kept key %s", rec["client"], kept.Public())
		}
	}
	if conns[0]["remote"] == conns[1]["remote"] {
		t.Fatal("the redial reused the first endpoint's key")
	}
}

// At a gateway the TUI says so before it takes the screen, sends nothing,
// and does not ask again.
func TestGatewayEndsTheTUI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	gw := introtest.StartGateway(t, introtest.GatewayOptions{})
	cfg := Config{Server: gw.ID(), Addrs: []string{gw.Addr()}, Key: keptKey(t)}

	// Run returns before any program starts (a program would need a
	// terminal, which a test has not).
	if err := Run(ctx, cfg); !errors.Is(err, ErrGateway) {
		t.Fatalf("Run at a gateway = %v, want ErrGateway", err)
	}
	if n := len(gw.Clients()); n != 1 {
		t.Fatalf("Run knocked %d times, want once", n)
	}

	c := newClient(cfg.Server, cfg.Addrs, cfg.Key)
	defer c.close()
	var r api.RequestsReply
	for i := range 3 {
		err := c.call(ctx, api.TRequests, nil, api.TRequestsReply, &r)
		if !errors.Is(err, ErrGateway) || !isFinal(err) {
			t.Fatalf("exchange %d at a gateway = %v, want ErrGateway, final", i, err)
		}
	}
	if n := len(gw.Clients()); n != 2 {
		t.Fatalf("three exchanges dialed %d times, want once (it is final)", n-1)
	}
	if gw.Streams() != 0 {
		t.Fatalf("%d streams were sent to the gateway", gw.Streams())
	}
}

// A server that refuses this client ends the TUI with the reason, and no
// loop asks again: not the two-second poll, not the watch and log retries.
func TestRefusalEndsTheTUI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const reason = "this key is not registered: add it at https://gateway.example/keys"
	gw := introtest.StartGateway(t, introtest.GatewayOptions{RefuseCode: introduction.CodeNotRegistered, RefuseReason: reason})
	cfg := Config{Server: gw.ID(), Addrs: []string{gw.Addr()}, Key: keptKey(t)}

	err := Run(ctx, cfg)
	r, ok := introduction.AsRefusal(err)
	if !ok || r.Reason != reason {
		t.Fatalf("Run = %v, want the refusal with its reason", err)
	}

	c := newClient(cfg.Server, cfg.Addrs, cfg.Key)
	defer c.close()
	var rr api.RequestsReply
	first := c.call(ctx, api.TRequests, nil, api.TRequestsReply, &rr)
	if !isRefusal(first) || !isFinal(first) {
		t.Fatalf("exchange = %v, want a refusal", first)
	}
	before := len(gw.Clients())
	if err := c.call(ctx, api.TRequests, nil, api.TRequestsReply, &rr); !isRefusal(err) {
		t.Fatalf("second exchange = %v", err)
	}
	if n := len(gw.Clients()) - before; n != 0 {
		t.Fatalf("a refused client knocked again (%d dials)", n)
	}

	// The root: any message that carries the refusal quits with it.
	for name, msg := range map[string]tea.Msg{
		"poll":         netErrMsg{op: "requests", err: first},
		"action":       actionDoneMsg{op: "cancel", requestID: "r", err: first},
		"watch start":  watchFailedMsg{seq: 1, err: first},
		"watch stream": watchEventMsg{seq: 1, ev: watchEvent{err: first}},
		"log start":    logFailedMsg{seq: 1, err: first},
		"log stream":   logEventMsg{seq: 1, ev: logEvent{err: first}},
	} {
		next, cmd := newRoot(c, cfg.Server).Update(msg)
		if next.(rootModel).fatal == nil || cmd == nil {
			t.Fatalf("%s: the root did not quit on a refusal", name)
		}
		if _, quit := cmd().(tea.QuitMsg); !quit {
			t.Fatalf("%s: the root's command is not quit", name)
		}
	}
	// A transport failure still only shows on the status line.
	next, _ := newRoot(c, cfg.Server).Update(netErrMsg{op: "requests", err: errors.New("connection lost")})
	if rm := next.(rootModel); rm.fatal != nil || rm.netErr == nil {
		t.Fatalf("a lost connection ended the TUI: %+v", rm.fatal)
	}

	// The builds view's tick: a refused watch or log stream is not retried
	// (an answered error is not either; a transport failure is).
	for name, tc := range map[string]struct {
		err   error
		retry bool
	}{
		"refusal":         {first, false},
		"gateway":         {ErrGateway, false},
		"answered error":  {&api.ServerError{Code: "not-found", Text: "gone"}, false},
		"transport error": {errors.New("stream reset"), true},
	} {
		m := newBuildsModel(c)
		m.mode, m.reqID, m.watchErr = modeLogs, "r", tc.err
		m.logNode, m.logErr = "buildrun_x", tc.err
		next, cmd := m.update(tickMsg(time.Now()))
		if retried := next.watchPending || next.logPending; retried != tc.retry {
			t.Fatalf("%s: retried=%v, want %v", name, retried, tc.retry)
		}
		if (cmd != nil) != tc.retry && !tc.retry {
			// tea.Batch of nothing is nil; a retry would have armed cmds.
			t.Fatalf("%s: the tick armed a command", name)
		}
	}

	// The build view (remote-build, watch): a refusal ends it like an
	// answered error does, with the refusal as its error.
	bv := testView(t, &fakeStreams{})
	end, cmd := bv.watchDown(first)
	if end.(buildView).fatal == nil || cmd == nil {
		t.Fatal("the build view did not end on a refusal")
	}
	bv = testView(t, &fakeStreams{})
	bv.watchErr, bv.watchPending = first, false
	after, _ := bv.Update(bvTickMsg(time.Now()))
	if after.(buildView).watchPending {
		t.Fatal("the build view's tick retried a refused watch")
	}
}
