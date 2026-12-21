package logx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/arguv/go-wallet-service/internal/logx"
)

func TestRequestIDAddedToRecords(t *testing.T) {
	var buf bytes.Buffer
	l := logx.New(&buf, slog.LevelInfo)
	ctx := logx.WithRequestID(context.Background(), "req-1")
	l.InfoContext(ctx, "hello", "k", "v")
	var m map[string]any
	if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	if m["request_id"] != "req-1" || m["msg"] != "hello" {
		t.Fatalf("%v", m)
	}
	if logx.RequestID(context.Background()) != "" {
		t.Fatal("empty ctx has request id")
	}
	if _, ok := logx.ParseLevel("bogus"); ok {
		t.Fatal("bogus level accepted")
	}
	if lv, ok := logx.ParseLevel("WARN"); !ok || lv != slog.LevelWarn {
		t.Fatal("warn")
	}
}
