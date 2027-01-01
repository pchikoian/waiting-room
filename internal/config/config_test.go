package config

import (
	"path/filepath"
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
	if s.AdmitBurst != 20 || time.Duration(s.SessionIdleTTL) != 10*time.Minute || !s.KeepHost() ||
		s.WaitingPage.Status != 429 || s.WaitingPage.Redirect != nil {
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

func TestLoadSitesFixture(t *testing.T) {
	sites, err := LoadSites("testdata/sites.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(sites) != 3 {
		t.Fatalf("got %d sites, want 3", len(sites))
	}
	byID := map[string]Site{}
	for _, s := range sites {
		byID[s.ID] = s
	}

	ch := byID["concert-hall"]
	if len(ch.Hosts) != 2 || ch.AdmitBurst != 50 || time.Duration(ch.SessionMaxTTL) != 90*time.Minute ||
		ch.WaitingPage.Title != "Concert Hall: Summer Tour 2027" {
		t.Errorf("concert-hall = %+v", ch)
	}
	fc := byID["football-club"]
	if fc.KeepHost() || fc.AdmitRatePerMin != 0 || fc.AdmitBurst != 1 ||
		time.Duration(fc.QueueAbandonTTL) != 2*time.Minute || fc.UpstreamURL.Scheme != "https" {
		t.Errorf("football-club = %+v", fc)
	}
	if fc.WaitingPage.Status != 503 || fc.WaitingPage.Redirect == nil || fc.WaitingPage.Redirect.Host != "wait.football-club.test" {
		t.Errorf("football-club waiting page = %+v", fc.WaitingPage)
	}
	if ch.WaitingPage.Status != 429 {
		t.Errorf("default status = %d, want 429", ch.WaitingPage.Status)
	}
	if fc.WaitingPage.Title == "" || fc.WaitingPage.Message == "" {
		t.Error("default waiting page text not applied")
	}
	th := byID["theatre-42"]
	if th.Hosts[0] != "theatre-42.test" || th.AdmitBurst != 5 {
		t.Errorf("theatre-42 = %+v", th)
	}
}

func TestLoadSitesInvalidFixtures(t *testing.T) {
	files, err := filepath.Glob("testdata/invalid/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			if _, err := LoadSites(f); err == nil {
				t.Error("expected validation error")
			}
		})
	}
}

func TestLoadSitesMissingFile(t *testing.T) {
	if _, err := LoadSites("testdata/does-not-exist.yaml"); err == nil {
		t.Fatal("expected error")
	}
}

func TestParseSitesExpireRules(t *testing.T) {
	sites, err := ParseSites([]byte(`
sites:
  - id: tickets-a
    hosts: [a.test]
    upstream: http://a:80
    max_active: 10
    session_expire_rules:
      - pattern: '^/update\?finish(&|$)'
        methods: [" get ", "post"]
        grace: 15s
      - pattern: '^/logout$'
      - pattern: '^/fast$'
        grace: 1ms
`))
	if err != nil {
		t.Fatal(err)
	}
	rules := sites[0].SessionExpireRules
	if len(rules) != 3 {
		t.Fatalf("got %d rules, want 3", len(rules))
	}
	if rules[0].Re == nil || !rules[0].Re.MatchString("/update?finish") ||
		len(rules[0].Methods) != 2 || rules[0].Methods[0] != "GET" || rules[0].Methods[1] != "POST" ||
		time.Duration(rules[0].Grace) != 15*time.Second {
		t.Errorf("rule[0] = %+v", rules[0])
	}
	if rules[1].Re == nil || len(rules[1].Methods) != 0 || rules[1].Grace != 0 {
		t.Errorf("rule[1] = %+v", rules[1])
	}
	if rules[2].Re == nil || time.Duration(rules[2].Grace) != time.Millisecond {
		t.Errorf("rule[2] = %+v", rules[2])
	}

	bad := map[string]string{
		"empty method": `
sites:
  - id: a
    hosts: [a.test]
    upstream: http://a:80
    max_active: 1
    session_expire_rules:
      - pattern: '^/done$'
        methods: [""]`,
		"unknown field in rule": `
sites:
  - id: a
    hosts: [a.test]
    upstream: http://a:80
    max_active: 1
    session_expire_rules:
      - pattern: '^/done$'
        extra: true`,
	}
	for name, y := range bad {
		if _, err := ParseSites([]byte(y)); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
}
