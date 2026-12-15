package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// TestRunServesAndShutsDown starts the whole service against fake Redis and a
// fake ticket system, makes requests, then cancels and expects a clean exit.
func TestRunServesAndShutsDown(t *testing.T) {
	mr := miniredis.RunT(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "fake ticket system")
	}))
	t.Cleanup(upstream.Close)

	cfg := filepath.Join(t.TempDir(), "sites.yaml")
	if err := os.WriteFile(cfg, []byte(`
sites:
  - id: demo
    hosts: [demo.test]
    upstream: `+upstream.URL+`
    max_active: 1
`), 0o600); err != nil {
		t.Fatal(err)
	}
	pub, internal := freeAddr(t), freeAddr(t)
	t.Setenv("LISTEN_ADDR", pub)
	t.Setenv("METRICS_ADDR", internal)
	t.Setenv("CONFIG_FILE", cfg)
	t.Setenv("REDIS_ADDR", mr.Addr())
	t.Setenv("COOKIE_SECRET", strings.Repeat("s", 32))
	t.Setenv("ADMIN_TOKEN", "test-token")

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- run(ctx, slog.New(slog.DiscardHandler)) }()

	waitOK(t, "http://"+internal+"/readyz")

	req, _ := http.NewRequest(http.MethodGet, "http://"+pub+"/", nil)
	req.Host = "demo.test"
	req.Header.Set("Accept", "text/html")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "fake ticket system" {
		t.Fatalf("first visitor got %q", body)
	}

	resp, err = http.Get("http://" + internal + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `waiting_room_admitted_total{site="demo",via="direct"} 1`) {
		t.Fatal("metrics missing direct admission")
	}

	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not shut down")
	}
}

func TestRunConfigErrors(t *testing.T) {
	t.Run("missing secret", func(t *testing.T) {
		t.Setenv("COOKIE_SECRET", "")
		if err := run(context.Background(), slog.New(slog.DiscardHandler)); err == nil {
			t.Fatal("expected error")
		}
	})
	t.Run("missing sites file", func(t *testing.T) {
		t.Setenv("COOKIE_SECRET", strings.Repeat("s", 32))
		t.Setenv("CONFIG_FILE", filepath.Join(t.TempDir(), "nope.yaml"))
		if err := run(context.Background(), slog.New(slog.DiscardHandler)); err == nil {
			t.Fatal("expected error")
		}
	})
}

func waitOK(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s never became ready", url)
}
