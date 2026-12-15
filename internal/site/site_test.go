package site

import (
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
    paused: true
`))
	if err != nil {
		t.Fatal(err)
	}
	return sites
}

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

func TestLimitsComeFromFile(t *testing.T) {
	r := NewRegistry(fakeSites(t))
	s := r.ByID("concert-hall")
	want := store.Limits{MaxActive: 1500, AdmitRatePerMin: 300, AdmitBurst: 50}
	if got := s.Limits(); got != want {
		t.Fatalf("limits = %+v, want %+v", got, want)
	}
	p := s.Params()
	if p.IdleTTL != 15*time.Minute || p.MaxTTL != 90*time.Minute || p.AbandonTTL != 45*time.Second || p.Limits != want {
		t.Fatalf("params = %+v", p)
	}
	if !r.ByID("theatre-42").Limits().Paused {
		t.Fatal("paused: true in the file not applied")
	}
}
