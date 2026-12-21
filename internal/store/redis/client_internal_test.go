package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
)

// MQA-2: go-redis log lines become one structured JSON warning each.
func TestSlogAdapter(t *testing.T) {
	var buf bytes.Buffer
	a := slogAdapter{log: slog.New(slog.NewJSONHandler(&buf, nil))}
	a.Printf(context.Background(), "redis: connection pool: failed to dial after %d attempts: %s", 1, "connection refused")
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("not one JSON record: %q: %v", buf.String(), err)
	}
	if rec["level"] != "WARN" || rec["msg"] != "redis client" ||
		rec["detail"] != "redis: connection pool: failed to dial after 1 attempts: connection refused" {
		t.Fatalf("record = %v", rec)
	}
	buf.Reset()
	a.Printf(nil, "no context") //nolint:staticcheck // go-redis may pass a nil context
	if buf.Len() == 0 {
		t.Fatal("nil context dropped the line")
	}
}
