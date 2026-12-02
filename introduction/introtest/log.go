package introtest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
)

// Log captures what a logger was given, so that a test can ask what a
// server or a client said: who connected where, with which kept key.
type Log struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// NewLog returns a logger (debug level) and the capture behind it.
func NewLog() (*slog.Logger, *Log) {
	l := &Log{}
	return slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug})), l
}

// Write makes Log the handler's sink.
func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// Records returns every record logged so far whose attributes hold all of
// match (attribute → value as printed; "msg" is the message).
func (l *Log) Records(match map[string]string) []map[string]any {
	l.mu.Lock()
	lines := bytes.Split(bytes.TrimSpace(l.buf.Bytes()), []byte("\n"))
	l.mu.Unlock()
	var out []map[string]any
next:
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		for k, want := range match {
			if got, ok := rec[k]; !ok || fmt.Sprint(got) != want {
				continue next
			}
		}
		out = append(out, rec)
	}
	return out
}
