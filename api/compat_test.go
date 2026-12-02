package api

import (
	"bytes"
	"testing"

	"github.com/fxamacker/cbor/v2"

	"github.com/jobs-build/jobs-iroh/wire"
)

// replyFrame encodes a reply as a server that is not this code would: the
// envelope and the body as plain maps, so that a test can add fields this
// client does not know and leave optional ones out.
func replyFrame(t *testing.T, typ string, body map[string]any, envelopeExtra map[string]any) []byte {
	t.Helper()
	env := map[string]any{"t": typ, "b": body}
	for k, v := range envelopeExtra {
		env[k] = v
	}
	payload, err := cbor.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return frameOf(payload)
}

// Replies of another server of the client protocol — a gateway, a later
// jobs-server — may carry fields this client does not know and leave out
// the optional ones: the client reads what it knows and passes over the
// rest. Every reply a gateway sends (submitted, snapshot, log-view,
// log-chunk, ok, error) is held to that here.
func TestRepliesWithUnknownAndMissingFields(t *testing.T) {
	read := func(raw []byte, wantType string, v any) {
		t.Helper()
		typ, body, err := ReadFrame(bytes.NewReader(raw))
		if err != nil || typ != wantType {
			t.Fatalf("ReadFrame: %q, %v; want %q", typ, err, wantType)
		}
		if v == nil {
			return
		}
		if err := DecodeBody(body, v); err != nil {
			t.Fatalf("DecodeBody(%s): %v", wantType, err)
		}
	}
	extra := map[string]any{"queuePosition": 3, "owner": map[string]any{"name": "ada", "teams": []string{"a", "b"}}}

	// submitted: unknown fields beside the two this client reads.
	var sub Submitted
	read(replyFrame(t, TSubmitted, map[string]any{
		"requestId": "r-1", "k": []byte{1, 2, 3},
		"queuePosition": 3, "owner": extra["owner"],
	}, map[string]any{"v": 2}), TSubmitted, &sub)
	if sub.RequestID != "r-1" || !bytes.Equal(sub.K, []byte{1, 2, 3}) {
		t.Fatalf("submitted = %+v", sub)
	}

	// snapshot: the least a server may send — no nodes, no terminal, no
	// error — and counts with fewer fields than this client's.
	var snap Snapshot
	read(replyFrame(t, TSnapshot, map[string]any{
		"requestId": "r-1", "phase": "running",
		"counts": map[string]any{"total": 4, "done": 1},
	}, nil), TSnapshot, &snap)
	if snap.RequestID != "r-1" || snap.Phase != "running" || snap.Terminal || snap.Nodes != nil ||
		snap.Counts != (wire.Counts{Total: 4, Done: 1}) {
		t.Fatalf("minimal snapshot = %+v", snap)
	}

	// snapshot: everything, with unknown fields at every level, and nodes
	// that leave out label, runner, elapsedMs, deps and cached.
	snap = Snapshot{}
	read(replyFrame(t, TSnapshot, map[string]any{
		"requestId": "r-1", "phase": "failed", "terminal": true, "error": "no runners",
		"counts": map[string]any{"total": 2, "done": 1, "running": 0, "failed": 1, "waiting": 0, "skipped": 9},
		"nodes": []any{
			map[string]any{"node": "buildrun_x", "phase": "failed", "gen": 2, "errSummary": "exit 1", "attempts": 2, "cost": 1.5},
			map[string]any{"node": "pin_y", "phase": "done", "gen": 1},
		},
		"owner": extra["owner"], "serverTime": 1796212800,
	}, nil), TSnapshot, &snap)
	if !snap.Terminal || snap.Error != "no runners" || snap.Counts.Failed != 1 || len(snap.Nodes) != 2 {
		t.Fatalf("full snapshot = %+v", snap)
	}
	if n := snap.Nodes[0]; n.Node != "buildrun_x" || n.Gen != 2 || n.ErrSummary != "exit 1" || n.Label != "" || n.Deps != nil || n.Cached {
		t.Fatalf("node 0 = %+v", n)
	}
	if n := snap.Nodes[1]; n.Node != "pin_y" || n.Phase != "done" || n.Runner != "" || n.ElapsedMs != 0 {
		t.Fatalf("node 1 = %+v", n)
	}

	// log-view: head, gap and tail are all optional.
	var view LogView
	read(replyFrame(t, TLogView, map[string]any{"node": "buildrun_x", "gen": 1, "truncated": false}, nil), TLogView, &view)
	if view.Node != "buildrun_x" || view.Gen != 1 || view.Head != nil || view.Tail != nil || view.GapSize != 0 {
		t.Fatalf("log view = %+v", view)
	}
	// …and an empty map is a view of nothing, not an error.
	view = LogView{}
	read(replyFrame(t, TLogView, map[string]any{}, nil), TLogView, &view)

	// log-chunk with an unknown field.
	var chunk wire.LogChunk
	read(replyFrame(t, TLogChunk, map[string]any{"gen": 1, "stream": "stdout", "seq": 7, "data": []byte("hi"), "ts": 12345}, nil), TLogChunk, &chunk)
	if chunk.Seq != 7 || string(chunk.Data) != "hi" {
		t.Fatalf("log chunk = %+v", chunk)
	}

	// error: what a gateway answers every frame it does not serve with —
	// printed as it is, whatever else it carries.
	var e Error
	read(replyFrame(t, TError, map[string]any{"code": "unsupported", "text": "a gateway does not serve stats", "hint": "ask the operator", "retryAfter": 0}, nil), TError, &e)
	if e.Code != "unsupported" || e.Text != "a gateway does not serve stats" {
		t.Fatalf("error = %+v", e)
	}

	// ok: no body at all, and unknown fields in the envelope.
	read(replyFrame(t, TOK, nil, map[string]any{"trace": "abc"}), TOK, nil)
}
