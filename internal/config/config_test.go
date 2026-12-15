package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseSitesDefaults(t *testing.T) {
	sites, err := ParseSites([]byte(`
sites:
  - id: tickets-a
    hosts: [Tickets-A.example.com:443, a.example.com.]
    upstream: http://10.0.0.1:8080
    max_active: 100
    admit_rate_per_min: 120
`))
	if err != nil {
		t.Fatal(err)
	}
	s := sites[0]
	if s.Hosts[0] != "tickets-a.example.com" || s.Hosts[1] != "a.example.com" {
		t.Errorf("hosts not normalized: %v", s.Hosts)
	}
	if s.AdmitBurst != 20 || time.Duration(s.SessionIdleTTL) != 10*time.Minute || !s.KeepHost() {
		t.Errorf("defaults not applied: %+v", s)
	}
}

func TestParseSitesValidation(t *testing.T) {
	cases := map[string]string{
		"duplicate host": `
sites:
  - {id: a, hosts: [x.com], upstream: "http://u", max_active: 1}
  - {id: b, hosts: [X.com], upstream: "http://u", max_active: 1}`,
		"bad id":        `sites: [{id: "A_B", hosts: [x], upstream: "http://u", max_active: 1}]`,
		"bad upstream":  `sites: [{id: a, hosts: [x], upstream: "ftp://u", max_active: 1}]`,
		"no max":        `sites: [{id: a, hosts: [x], upstream: "http://u"}]`,
		"short abandon": `sites: [{id: a, hosts: [x], upstream: "http://u", max_active: 1, queue_abandon_ttl: 5s}]`,
		"idle > max":    `sites: [{id: a, hosts: [x], upstream: "http://u", max_active: 1, session_idle_ttl: 2h, session_max_ttl: 1h}]`,
		"unknown field": `sites: [{id: a, hosts: [x], upstream: "http://u", max_active: 1, typo: 1}]`,
		"empty":         `sites: []`,
	}
	for name, y := range cases {
		if _, err := ParseSites([]byte(y)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestNormalizeHost(t *testing.T) {
	for in, want := range map[string]string{
		"Example.COM":    "example.com",
		"example.com:80": "example.com",
		"example.com.":   "example.com",
		"[::1]:8080":     "::1",
		"::1":            "::1",
		" a.b ":          "a.b",
	} {
		if got := NormalizeHost(in); got != want {
			t.Errorf("NormalizeHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLoadEnvRequiresSecret(t *testing.T) {
	t.Setenv("COOKIE_SECRET", "short")
	if _, err := LoadEnv(); err == nil || !strings.Contains(err.Error(), "COOKIE_SECRET") {
		t.Fatalf("err = %v", err)
	}
	t.Setenv("COOKIE_SECRET", strings.Repeat("x", 32))
	t.Setenv("TRUSTED_PROXIES", "10.0.0.0/8, 127.0.0.1")
	e, err := LoadEnv()
	if err != nil || len(e.TrustedProxies) != 2 {
		t.Fatalf("env = %+v, %v", e, err)
	}
}
