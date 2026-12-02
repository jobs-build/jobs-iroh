package clientcli

// The new client end to end on loopback: every remote command against a
// real jobs-server (section "jobs-server … on 0.37" of the 0.37 design), and
// the same commands at a stand-in gateway (what a client does there). No
// runner and no sandbox: the server's results are pre-seeded, as in
// TestRemoteBuildEndToEnd.

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/amber-store/core/key"
	"github.com/urfave/cli/v2"

	"github.com/jobs-build/jobs-iroh/amber"
	"github.com/jobs-build/jobs-iroh/api"
	"github.com/jobs-build/jobs-iroh/cover"
	"github.com/jobs-build/jobs-iroh/introduction"
	"github.com/jobs-build/jobs-iroh/introduction/introtest"
	"github.com/jobs-build/jobs-iroh/serve"
	"github.com/jobs-build/jobs-iroh/tui"
)

// startJobsServer runs a jobs-server on loopback until the test ends.
func startJobsServer(t *testing.T, ctx context.Context, opts serve.Options) *serve.Server {
	t.Helper()
	ready := make(chan *serve.Server, 1)
	done := make(chan error, 1)
	srvCtx, stopSrv := context.WithCancel(ctx)
	t.Cleanup(func() {
		stopSrv()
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

// seededSource is a source tree whose build and test the server already
// holds the results of.
type seededSource struct {
	dir      string
	buildK   key.Key // the build definition's K
	testK    key.Key // the test definition's K
	f        key.Key // stand-in F (both)
	out      key.Key // build output
	kt       key.Key // the passed test's KT
	artifact string  // a file name in the output
}

// seedSource writes a source tree and pre-seeds srv with a finished build
// and a passed test of it: the submit's doneness fast path then completes
// either request without a runner.
func seedSource(t *testing.T, ctx context.Context, srv *serve.Server) seededSource {
	t.Helper()
	s := seededSource{dir: t.TempDir(), artifact: "artifact"}
	for name, content := range map[string]string{"BUILD.jobs": "# build\n", "TESTS.jobs": "# tests\n", "main.txt": "source\n"} {
		if err := os.WriteFile(filepath.Join(s.dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The server computes the tree key the client will: a source tree is
	// keyed by what it holds.
	treeKey, err := srv.Store.IngestSourceDir(ctx, s.dir)
	if err != nil {
		t.Fatal(err)
	}
	params, err := parseParams(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, s.buildK, err = definitionFor(treeKey, "", "", "linux/amd64", params, false); err != nil {
		t.Fatal(err)
	}
	if _, s.testK, err = definitionFor(treeKey, "", "", "linux/amd64", params, true); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(outDir, s.artifact), bytes.Repeat([]byte("built! "), 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if s.out, err = srv.Store.IngestDir(ctx, outDir); err != nil {
		t.Fatal(err)
	}
	ktDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(ktDir, "job.cbor"), []byte("kt"), 0o644); err != nil {
		t.Fatal(err)
	}
	if s.kt, err = srv.Store.IngestDir(ctx, ktDir); err != nil {
		t.Fatal(err)
	}
	s.f = treeKey
	for name, k := range map[string]key.Key{
		"build-from:" + s.buildK.String():   s.f,
		"build-output:" + s.f.String():      s.out,
		"build-output-deps:" + s.f.String(): s.out,
		"build-from:" + s.testK.String():    s.f,
		cover.TestPassedRef(s.f):            s.kt,
	} {
		if err := srv.Store.PutRef(ctx, name, k); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// withFlags puts the connection flags where the CLI reads them: after the
// command's own words and before its positional arguments, which follow a
// "--" in args (flags after a positional are not parsed).
func withFlags(args, flags []string) []string {
	for i, a := range args {
		if a == "--" {
			out := append([]string{}, args[:i]...)
			out = append(out, flags...)
			return append(out, args[i+1:]...)
		}
	}
	return append(append([]string{}, args...), flags...)
}

// runCLI runs one jobs-client command in-process.
func runCLI(ctx context.Context, args ...string) (stdout, stderr string, err error) {
	app := App()
	var out, errOut bytes.Buffer
	app.Writer, app.ErrWriter = &out, &errOut
	app.ExitErrHandler = func(*cli.Context, error) {} // keep os.Exit out of tests
	err = app.RunContext(ctx, append([]string{"jobs-client"}, args...))
	return out.String(), errOut.String(), err
}

var requestIDRe = regexp.MustCompile(`submitted request (\S+)`)

// requestID picks the request ID out of a remote-build's stderr.
func requestID(t *testing.T, stderr string) string {
	t.Helper()
	m := requestIDRe.FindStringSubmatch(stderr)
	if m == nil {
		t.Fatalf("no submit line in:\n%s", stderr)
	}
	return m[1]
}

// localKey reads a ref of the client store under dataDir.
func localKey(t *testing.T, ctx context.Context, dataDir, name string) (key.Key, bool) {
	t.Helper()
	st, err := amber.Open(filepath.Join(dataDir, "store"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	k, ok, err := st.GetKey(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	return k, ok
}

func TestKeyCommand(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "data") // made at first use
	out, errOut, err := runCLI(ctx, "key", "--data-dir", dataDir)
	if err != nil {
		t.Fatalf("key: %v\n%s", err, errOut)
	}
	if !regexp.MustCompile(`^[0-9a-f]{64}\n$`).MatchString(out) {
		t.Fatalf("key printed %q, want 64 lower-case hex characters and a newline, nothing else", out)
	}
	sk, err := introduction.LoadOrCreateKey(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if out != sk.Public().String()+"\n" {
		t.Fatalf("key printed %q, the file's key is %s", out, sk.Public())
	}
	// Kept: the same ID again, and through the environment too.
	again, _, err := runCLI(ctx, "key", "--data-dir", dataDir)
	if err != nil || again != out {
		t.Fatalf("second key = %q, %v; want %q", again, err, out)
	}
	t.Setenv("JOBS_DATA_DIR", dataDir)
	env, _, err := runCLI(ctx, "key")
	if err != nil || env != out {
		t.Fatalf("key by JOBS_DATA_DIR = %q, %v; want %q", env, err, out)
	}
	// It opens no store and takes no lock: the data directory holds the
	// key and nothing else.
	ents, err := os.ReadDir(dataDir)
	if err != nil || len(ents) != 1 || ents[0].Name() != introduction.KeyFile {
		t.Fatalf("data directory after `key`: %v, %v", ents, err)
	}
}

// Every remote command of a 0.37 client works at a 0.37 jobs-server, each
// connection introduced with the one kept key.
func TestClientAtJobsServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	srvLogger, srvLog := introtest.NewLog()
	srv := startJobsServer(t, ctx, serve.Options{DataEndpoints: 3, GCRetention: time.Hour, Logger: srvLogger})
	src := seedSource(t, ctx, srv)
	dataDir := t.TempDir()
	at := []string{"--server", srv.Endpoint.ID().String(), "--addr", srv.Endpoint.LocalAddr().String(), "--data-dir", dataDir}
	run := func(args ...string) (string, string) {
		t.Helper()
		out, errOut, err := runCLI(ctx, withFlags(args, at)...)
		if err != nil {
			t.Fatalf("jobs-client %s: %v\nstdout:\n%s\nstderr:\n%s", strings.Join(args, " "), ErrorLine(err), out, errOut)
		}
		return out, errOut
	}

	// remote-build, sharded: the source goes up and the output comes home
	// over the data endpoints.
	out, errOut := run("remote-build", "--source", src.dir, "--platform", "linux/amd64", "--conns", "4")
	if !strings.Contains(out, "build:  "+src.f.String()) || !strings.Contains(out, "output: "+src.out.String()) {
		t.Fatalf("remote-build stdout:\n%s\nstderr:\n%s", out, errOut)
	}
	if !strings.Contains(errOut, "build: DONE · ") {
		t.Fatalf("remote-build stderr lacks the verdict:\n%s", errOut)
	}
	if got, ok := localKey(t, ctx, dataDir, "build-output:"+src.f.String()); !ok || got != src.out {
		t.Fatalf("the output was not pulled home: %s %v", got, ok)
	}
	first := requestID(t, errOut)
	if n := len(srvLog.Records(map[string]string{"msg": "connected", "service": "amber-admin-data"})); n != 3 {
		t.Fatalf("remote-build --conns 4 made %d connections to the data endpoints, want 3", n)
	}

	// A second run, unsharded: nothing to push, nothing to pull, and the
	// server answers the request from what it has — every node (cached).
	out, errOut = run("remote-build", "--source", src.dir, "--platform", "linux/amd64", "--conns", "1")
	if !strings.Contains(out, "output: "+src.out.String()) {
		t.Fatalf("second remote-build stdout:\n%s", out)
	}
	if strings.Contains(errOut, "[push]") || strings.Contains(errOut, "[pull]") {
		t.Fatalf("the second run moved objects:\n%s", errOut)
	}
	second := requestID(t, errOut)
	if second == first {
		t.Fatal("the second run got the first run's request ID")
	}
	if n := len(srvLog.Records(map[string]string{"msg": "connected", "service": "amber-admin-data"})); n != 3 {
		t.Fatalf("remote-build --conns 1 dialed data endpoints (%d connections in all, want still 3)", n)
	}
	key0, err := loadClientKey(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := dialAPI(ctx, srv.Endpoint.ID().String(), []string{srv.Endpoint.LocalAddr().String()}, alpnBuild, key0)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := peekSnapshot(ctx, bc, second)
	bc.Close()
	if err != nil || !snap.Terminal || snap.Phase != "done" || len(snap.Nodes) == 0 {
		t.Fatalf("second request: %+v, %v", snap, err)
	}
	for _, n := range snap.Nodes {
		if !n.Cached {
			t.Fatalf("node %s of the second run is not (cached)", n.Node)
		}
	}

	// remote-test.
	out, errOut = run("remote-test", "--source", src.dir, "--platform", "linux/amd64", "--conns", "4")
	if !strings.Contains(out, "test:   "+src.f.String()) || !strings.Contains(out, "passed: "+src.kt.String()) {
		t.Fatalf("remote-test stdout:\n%s\nstderr:\n%s", out, errOut)
	}
	if !strings.Contains(errOut, "test: DONE · ") {
		t.Fatalf("remote-test stderr lacks the verdict:\n%s", errOut)
	}
	testReq := requestID(t, errOut)
	if got, ok := localKey(t, ctx, dataDir, cover.TestPassedRef(src.kt)); !ok || got != src.kt {
		t.Fatalf("the test memo was not written home: %s %v", got, ok)
	}
	// …and a second one is as (cached) as the build's.
	_, errOut = run("remote-test", "--source", src.dir, "--platform", "linux/amd64", "--conns", "1")
	if !strings.Contains(errOut, "test: DONE · ") || strings.Contains(errOut, "[push]") {
		t.Fatalf("second remote-test:\n%s", errOut)
	}

	// watch re-attaches to either.
	for _, id := range []string{first, testReq} {
		if _, errOut = run("watch", "--request-id", id, "--no-tui"); !strings.Contains(errOut, "DONE") {
			t.Fatalf("watch %s:\n%s", id, errOut)
		}
	}
	// logs: a node without output answers the empty view.
	if out, errOut = run("logs", "--node", nodeName("buildrun", 1)); out != "" || !strings.Contains(errOut, "(no captured output)") {
		t.Fatalf("logs: %q\n%s", out, errOut)
	}
	// status.
	if out, _ = run("status"); !strings.Contains(out, first) || !strings.Contains(out, "  test  ") || !strings.Contains(out, "RUNNER") {
		t.Fatalf("status:\n%s", out)
	}
	// diagnose: nothing failed, and it says so rather than failing.
	if out, _ = run("diagnose", "--request", first); !strings.Contains(out, first) {
		t.Fatalf("diagnose:\n%s", out)
	}
	// admin.
	if out, _ = run("admin", "stats"); !strings.Contains(out, "refs:") || !strings.Contains(out, "gc retention:") {
		t.Fatalf("admin stats:\n%s", out)
	}
	if out, _ = run("admin", "fleet"); !strings.Contains(out, "no runners") {
		t.Fatalf("admin fleet:\n%s", out)
	}
	if out, _ = run("admin", "requests"); !strings.Contains(out, first) || !strings.Contains(out, second) {
		t.Fatalf("admin requests:\n%s", out)
	}
	outputRef := "build-output:" + src.f.String()
	if out, _ = run("admin", "refs", "--prefix", "build-output:"); !strings.Contains(out, outputRef+"\t"+src.out.String()) {
		t.Fatalf("admin refs:\n%s", out)
	}
	if out, _ = run("admin", "pin", "--", outputRef); out != outputRef+"\tpinned\n" {
		t.Fatalf("admin pin: %q", out)
	}
	if out, _ = run("admin", "unpin", "--", outputRef); out != outputRef+"\tunpinned\n" {
		t.Fatalf("admin unpin: %q", out)
	}
	if out, _ = run("admin", "gc"); !strings.Contains(out, "refs:") || !strings.Contains(out, "store:") {
		t.Fatalf("admin gc:\n%s", out)
	}
	// retry and delete. Nothing failed here: --failed finds none, and a
	// done request is the server's "not failed" — its answer, so the frame
	// went through.
	if out, _ = run("retry", "--failed"); !strings.Contains(out, "no failed requests") {
		t.Fatalf("retry --failed:\n%s", out)
	}
	if _, errOut, err := runCLI(ctx, withFlags([]string{"retry", "--request-id", first}, at)...); err == nil || !strings.Contains(errOut, "not failed") {
		t.Fatalf("retry of a done request: %v\n%s", err, errOut)
	}
	if out, _ = run("delete", "--request-id", second, "--request-id", testReq); !strings.Contains(out, "deleted "+second) || !strings.Contains(out, "deleted "+testReq) {
		t.Fatalf("delete:\n%s", out)
	}
	if out, _ = run("admin", "requests"); strings.Contains(out, second) || !strings.Contains(out, first) {
		t.Fatalf("admin requests after delete:\n%s", out)
	}

	// One key for all of it: every connection the server took on a client
	// ALPN names the client's kept key — and none came from an endpoint
	// bound with it.
	sk, err := introduction.LoadOrCreateKey(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	kept := sk.Public().String()
	keyOut, _, err := runCLI(ctx, "key", "--data-dir", dataDir)
	if err != nil || keyOut != kept+"\n" {
		t.Fatalf("jobs-client key = %q, %v; the commands used %s", keyOut, err, kept)
	}
	conns := srvLog.Records(map[string]string{"msg": "connected"})
	services := map[string]int{}
	for _, rec := range conns {
		if rec["client"] != kept {
			t.Errorf("a %v connection was introduced as %v, want %s", rec["service"], rec["client"], kept)
		}
		if rec["remote"] == kept {
			t.Errorf("a %v connection came from an endpoint bound with the kept key", rec["service"])
		}
		services[fmt.Sprint(rec["service"])]++
	}
	for _, svc := range []string{"build", "admin", "amber-admin", "amber-admin-data"} {
		if services[svc] == 0 {
			t.Errorf("no connection on %s (saw %v)", svc, services)
		}
	}
	if refused := srvLog.Records(map[string]string{"msg": "connection refused"}); len(refused) != 0 {
		t.Errorf("the server refused connections of its own client: %v", refused)
	}
}

// What a client does at a gateway (the welcome byte 0x02): its own
// requests work; the commands a gateway does not serve say so themselves
// and send nothing.
func TestClientAtGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	srv := startJobsServer(t, ctx, serve.Options{})
	src := seedSource(t, ctx, srv)
	gw := introtest.StartGateway(t, introtest.GatewayOptions{
		UpstreamID:   srv.Endpoint.ID().String(),
		UpstreamAddr: srv.Endpoint.LocalAddr().String(),
	})
	dataDir := t.TempDir()
	at := []string{"--server", gw.ID(), "--addr", gw.Addr(), "--data-dir", dataDir}

	// remote-build, remote-test, watch, logs: work.
	out, errOut, err := runCLI(ctx, append([]string{"remote-build", "--source", src.dir, "--platform", "linux/amd64", "--conns", "4"}, at...)...)
	if err != nil {
		t.Fatalf("remote-build at a gateway: %v\n%s", ErrorLine(err), errOut)
	}
	if !strings.Contains(out, "output: "+src.out.String()) {
		t.Fatalf("remote-build stdout:\n%s", out)
	}
	if got, ok := localKey(t, ctx, dataDir, "build-output:"+src.f.String()); !ok || got != src.out {
		t.Fatalf("the output was not pulled home through the gateway: %s %v", got, ok)
	}
	req := requestID(t, errOut)
	out, errOut, err = runCLI(ctx, append([]string{"remote-test", "--source", src.dir, "--platform", "linux/amd64", "--conns", "1"}, at...)...)
	if err != nil || !strings.Contains(out, "passed: "+src.kt.String()) {
		t.Fatalf("remote-test at a gateway: %v\n%s\n%s", err, out, errOut)
	}
	if _, errOut, err = runCLI(ctx, append([]string{"watch", "--request-id", req, "--no-tui"}, at...)...); err != nil || !strings.Contains(errOut, "DONE") {
		t.Fatalf("watch at a gateway: %v\n%s", err, errOut)
	}
	if _, errOut, err = runCLI(ctx, append([]string{"logs", "--node", nodeName("buildrun", 1)}, at...)...); err != nil || !strings.Contains(errOut, "(no captured output)") {
		t.Fatalf("logs at a gateway: %v\n%s", err, errOut)
	}
	// Every connection so far was the one kept key's.
	sk, err := introduction.LoadOrCreateKey(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range gw.Clients() {
		if c != sk.Public().EndpointID() {
			t.Fatalf("the gateway met key %s, want only the kept key %s", c, sk.Public())
		}
	}

	// The rest say so themselves, and send nothing but their introduction.
	notServed := map[string][]string{
		"status":         {"status"},
		"diagnose":       {"diagnose", "--request", req},
		"delete":         {"delete", "--request-id", req},
		"retry":          {"retry", "--failed"},
		"admin stats":    {"admin", "stats"},
		"admin fleet":    {"admin", "fleet"},
		"admin requests": {"admin", "requests"},
		"admin refs":     {"admin", "refs"},
		"admin gc":       {"admin", "gc"},
		"admin pin":      {"admin", "pin", "--", "build-output:" + src.f.String()},
		"admin unpin":    {"admin", "unpin", "--", "build-output:" + src.f.String()},
		"tui":            {"tui"},
	}
	for command, args := range notServed {
		streams, conns := gw.Streams(), len(gw.Clients())
		out, errOut, err := runCLI(ctx, withFlags(args, at)...)
		if err == nil {
			t.Errorf("%s at a gateway succeeded:\n%s\n%s", command, out, errOut)
			continue
		}
		if got, want := ErrorLine(err), "jobs-client: "+command+" is not served by a gateway"; got != want {
			t.Errorf("%s at a gateway: %q, want %q", command, got, want)
		}
		if out != "" {
			t.Errorf("%s at a gateway printed %q", command, out)
		}
		if n := gw.Streams() - streams; n != 0 {
			t.Errorf("%s sent %d streams to the gateway, want nothing but the introduction", command, n)
		}
		if n := len(gw.Clients()) - conns; n != 1 {
			t.Errorf("%s made %d connections to the gateway, want 1", command, n)
		}
	}
	// The request the gateway's person deleted "by hand" is still there:
	// nothing reached the server.
	if _, _, err := runCLI(ctx, "watch", "--request-id", req, "--no-tui", "--server", srv.Endpoint.ID().String(), "--addr", srv.Endpoint.LocalAddr().String(), "--data-dir", dataDir); err != nil {
		t.Fatalf("the request is gone from the server behind the gateway: %v", err)
	}
}

// A gateway that does not take this client: the reason is printed as it
// came, in the client's sentence, by every command, and nobody tries again.
func TestClientRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "BUILD.jobs"), []byte("# recipe\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for code, reason := range map[uint64]string{
		introduction.CodeNotRegistered: "this key is not registered with the gateway: add it at https://gateway.example/keys",
		introduction.CodeNotAllowed:    "ada may not build here",
		introduction.CodeUnavailable:   "the gateway could not find out whose key this is; try again later",
	} {
		gw := introtest.StartGateway(t, introtest.GatewayOptions{RefuseCode: code, RefuseReason: reason})
		dataDir := t.TempDir()
		at := []string{"--server", gw.ID(), "--addr", gw.Addr(), "--data-dir", dataDir}
		want := "jobs-client: the server refused this client: " + reason
		commands := [][]string{
			{"remote-build", "--source", srcDir, "--platform", "linux/amd64"},
			{"remote-test", "--source", srcDir, "--test-file", "BUILD.jobs", "--platform", "linux/amd64"},
			{"watch", "--request-id", "x", "--no-tui"},
			{"logs", "--node", nodeName("buildrun", 1)},
			{"status"},
			{"diagnose", "--request", "x"},
			{"delete", "--request-id", "x"},
			{"retry", "--request-id", "x"},
			{"admin", "stats"},
			{"admin", "refs"},
			{"tui"},
		}
		for _, args := range commands {
			before := len(gw.Clients())
			_, errOut, err := runCLI(ctx, append(args, at...)...)
			if err == nil {
				t.Errorf("code %d: %s succeeded at a gateway that refuses this client", code, args[0])
				continue
			}
			if got := ErrorLine(err); got != want {
				t.Errorf("code %d: %s: %q, want %q\nstderr:\n%s", code, strings.Join(args, " "), got, want, errOut)
			}
			if r, ok := introduction.AsRefusal(err); !ok || r.Code != code {
				t.Errorf("code %d: %s: refusal %+v", code, args[0], r)
			}
			// Asked once: one connection, no second try.
			if n := len(gw.Clients()) - before; n != 1 {
				t.Errorf("code %d: %s knocked %d times, want once", code, args[0], n)
			}
		}
		if gw.Streams() != 0 {
			t.Errorf("code %d: %d streams were sent to a gateway that refused every connection", code, gw.Streams())
		}
		// The key it was refused for is the one `key` prints.
		keyOut, _, err := runCLI(ctx, "key", "--data-dir", dataDir)
		if err != nil || len(gw.Clients()) == 0 || keyOut != gw.Clients()[0].String()+"\n" {
			t.Errorf("code %d: jobs-client key = %q (%v), the gateway met %v", code, keyOut, err, gw.Clients())
		}
	}
}

// The error lines that are the client's own sentences.
func TestErrorLine(t *testing.T) {
	refusal := &introduction.Refusal{Code: introduction.CodeNotAllowed, Reason: "ada may not build here"}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errors.New("boom"), "error: boom"},
		{refusal, "jobs-client: the server refused this client: ada may not build here"},
		// Anywhere in the chain.
		{fmt.Errorf("push %q: %w", "x", fmt.Errorf("amberclient: connect: %w", refusal)), "jobs-client: the server refused this client: ada may not build here"},
		{errors.Join(errors.New("other"), fmt.Errorf("watch stream: %w", refusal)), "jobs-client: the server refused this client: ada may not build here"},
		{&notServedError{command: "admin stats"}, "jobs-client: admin stats is not served by a gateway"},
		{fmt.Errorf("x: %w", tui.ErrGateway), "jobs-client: tui is not served by a gateway"},
	} {
		if got := ErrorLine(tc.err); got != tc.want {
			t.Errorf("ErrorLine(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

// The diagnose hint after a failed request is for a jobs-server: a gateway
// does not serve diagnose.
func TestDiagnoseHintNotAtGateway(t *testing.T) {
	var b bytes.Buffer
	diagnoseHint(&b, false, "SERVER", "REQ")
	if got := b.String(); got != "full failure report (all attempts, durable): jobs-client diagnose --server SERVER --request REQ\n" {
		t.Fatalf("hint at a jobs-server: %q", got)
	}
	b.Reset()
	diagnoseHint(&b, true, "SERVER", "REQ")
	if b.Len() != 0 {
		t.Fatalf("hint at a gateway: %q", b.String())
	}

	// And through watch's build-view exit: a failed request at a gateway
	// keeps its exit status and loses only the hint.
	for _, gateway := range []bool{false, true} {
		app := App()
		var errOut bytes.Buffer
		app.ErrWriter = &errOut
		c := cliContext(app, "SERVER")
		err := finishWatchTUI(c, tui.BuildOutcome{HaveFinal: true, Final: api.Snapshot{Phase: "failed", Terminal: true}}, "REQ", gateway)
		if err == nil {
			t.Fatal("a failed request exited 0")
		}
		if got := strings.Contains(errOut.String(), "jobs-client diagnose"); got == gateway {
			t.Fatalf("gateway=%v: stderr %q", gateway, errOut.String())
		}
	}
}

// cliContext is a command context whose --server is set, for the helpers
// that read it.
func cliContext(app *cli.App, server string) *cli.Context {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String("server", server, "")
	return cli.NewContext(app, fs, nil)
}

// A client data directory of 0.36: the store there is a cache, but it is
// the person's to remove — every command that opens it says the one line,
// and leaves the directory as it was. The key commands, which open no
// store, still work, and the kept key is not among what to remove.
func TestClientRefusesOldStore(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	for _, p := range []string{"store/refs/MANIFEST-000001", "store/packstore/x", "cache/trees/abc/f", "refaccess.cbor"} {
		full := filepath.Join(dataDir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "BUILD.jobs"), []byte("# recipe\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"gc", "--data-dir", dataDir},
		{"build", "--data-dir", dataDir, "--source", srcDir},
		{"remote-build", "--data-dir", dataDir, "--source", srcDir, "--server", strings.Repeat("ab", 32), "--addr", "[::1]:1"},
	} {
		_, _, err := runCLI(ctx, args...)
		if !errors.Is(err, amber.ErrOldStore) {
			t.Fatalf("%s on a 0.36 data directory: %v, want amber.ErrOldStore", args[0], err)
		}
		line := ErrorLine(err)
		for _, want := range []string{"error: " + dataDir, "jobs-client", "0.36", "store/", "cache/", "refaccess.cbor"} {
			if !strings.Contains(line, want) {
				t.Errorf("%s: the line does not hold %q: %s", args[0], want, line)
			}
		}
		if strings.Contains(line, "client.key") || strings.Contains(line, "\n") {
			t.Errorf("%s: %q", args[0], line)
		}
		if _, err := os.Stat(filepath.Join(dataDir, "store", "lock")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s wrote into the old store: %v", args[0], err)
		}
		if b, err := os.ReadFile(filepath.Join(dataDir, "store/refs/MANIFEST-000001")); err != nil || string(b) != "old" {
			t.Fatalf("%s touched the old store: %q, %v", args[0], b, err)
		}
	}
	if out, _, err := runCLI(ctx, "key", "--data-dir", dataDir); err != nil || len(out) != 65 {
		t.Fatalf("key on a 0.36 data directory: %q, %v", out, err)
	}
}
