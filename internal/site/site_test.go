package site

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"waitingroom/internal/config"
	"waitingroom/internal/store"
)

// fakeSites is fake data shaped like a parsed sites file.
func fakeSites(t *testing.T) []config.Site {
	t.Helper()
	sites, err := config.ParseSites([]byte(`
sites:
  - id: concert-hall
    hosts: [tickets.concert-hall.test, www.concert-hall.test]
    upstream: http://10.20.0.11:8080
    max_active: 1500
    admit_rate_per_min: 300
    admit_burst: 50
    session_idle_ttl: 15m
    session_max_ttl: 90m
    queue_abandon_ttl: 45s
  - id: theatre-42
    hosts: [theatre-42.test]
    upstream: http://theatre-backend:9000
    max_active: 50
`))
	if err != nil {
		t.Fatal(err)
	}
	return sites
}

func ptr[T any](v T) *T { return &v }

func TestRegistryLookup(t *testing.T) {
	r := NewRegistry(fakeSites(t))
	for host, want := range map[string]string{
		"tickets.concert-hall.test":      "concert-hall",
		"WWW.Concert-Hall.test:443":      "concert-hall",
		"theatre-42.test.":               "theatre-42",
		"unknown.test":                   "",
		"":                               "",
		"tickets.concert-hall.test.evil": "",
	} {
		got := ""
		if s := r.ByHost(host); s != nil {
			got = s.ID()
		}
		if got != want {
			t.Errorf("ByHost(%q) = %q, want %q", host, got, want)
		}
	}
	if r.ByID("theatre-42") == nil || r.ByID("nope") != nil {
		t.Error("ByID lookup wrong")
	}
	if all := r.All(); len(all) != 2 || all[0].ID() != "concert-hall" {
		t.Errorf("All() order wrong: %v", all)
	}
}

func TestLimitsAndOverrides(t *testing.T) {
	s := NewRegistry(fakeSites(t)).ByID("concert-hall")
	want := store.Limits{MaxActive: 1500, AdmitRatePerMin: 300, AdmitBurst: 50}
	if got := s.Limits(); got != want {
		t.Fatalf("file limits = %+v, want %+v", got, want)
	}

	s.SetOverrides(store.Overrides{MaxActive: ptr(200), Paused: ptr(true)})
	want = store.Limits{MaxActive: 200, AdmitRatePerMin: 300, AdmitBurst: 50, Paused: true}
	if got := s.Limits(); got != want {
		t.Fatalf("partial override = %+v, want %+v", got, want)
	}

	s.SetOverrides(store.Overrides{AdmitRatePerMin: ptr(0.0), AdmitBurst: ptr(1)})
	want = store.Limits{MaxActive: 1500, AdmitRatePerMin: 0, AdmitBurst: 1}
	if got := s.Limits(); got != want {
		t.Fatalf("rate override = %+v, want %+v", got, want)
	}

	p := s.Params()
	if p.IdleTTL != 15*time.Minute || p.MaxTTL != 90*time.Minute || p.AbandonTTL != 45*time.Second || p.Limits != want {
		t.Fatalf("params = %+v", p)
	}
}

func TestRefresh(t *testing.T) {
	r := NewRegistry(fakeSites(t))
	ctx := context.Background()

	data := map[string]store.Overrides{"concert-hall": {MaxActive: ptr(10)}}
	load := func(_ context.Context, id string) (store.Overrides, error) { return data[id], nil }
	if err := r.Refresh(ctx, load); err != nil {
		t.Fatal(err)
	}
	if got := r.ByID("concert-hall").Limits().MaxActive; got != 10 {
		t.Fatalf("max_active = %d, want 10", got)
	}

	// A failed load keeps the last known overrides for that site.
	failing := func(_ context.Context, id string) (store.Overrides, error) {
		if id == "concert-hall" {
			return store.Overrides{}, errors.New("redis down")
		}
		return store.Overrides{Paused: ptr(true)}, nil
	}
	if err := r.Refresh(ctx, failing); err == nil {
		t.Fatal("expected error")
	}
	if got := r.ByID("concert-hall").Limits().MaxActive; got != 10 {
		t.Fatalf("lost overrides on error: max_active = %d", got)
	}
	if !r.ByID("theatre-42").Limits().Paused {
		t.Fatal("other sites should still refresh")
	}
}

func TestRefreshLoopStops(t *testing.T) {
	r := NewRegistry(fakeSites(t))
	ctx, cancel := context.WithCancel(context.Background())
	calls := make(chan string, 100)
	load := func(_ context.Context, id string) (store.Overrides, error) {
		calls <- id
		return store.Overrides{}, nil
	}
	done := make(chan struct{})
	go func() {
		r.RefreshLoop(ctx, load, 10*time.Millisecond, slog.New(slog.DiscardHandler))
		close(done)
	}()
	select {
	case <-calls:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh loop never ran")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh loop did not stop")
	}
}
