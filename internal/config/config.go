// Package config loads process settings from the environment and site
// definitions from a YAML file.
package config

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Env holds process-wide settings. Secrets come only from the environment.
type Env struct {
	ListenAddr     string
	MetricsAddr    string // internal listener: /metrics and the admin API
	ConfigFile     string
	RedisAddr      string
	RedisPassword  string
	RedisDB        int
	CookieSecret   string
	AdminToken     string // empty disables the admin API
	TrustedProxies []netip.Prefix
}

// LoadEnv reads Env from environment variables.
func LoadEnv() (Env, error) {
	e := Env{
		ListenAddr:    getenv("LISTEN_ADDR", ":8080"),
		MetricsAddr:   getenv("METRICS_ADDR", ":9090"),
		ConfigFile:    getenv("CONFIG_FILE", "sites.yaml"),
		RedisAddr:     getenv("REDIS_ADDR", "localhost:6379"),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		CookieSecret:  os.Getenv("COOKIE_SECRET"),
		AdminToken:    os.Getenv("ADMIN_TOKEN"),
	}
	var errs []error
	if v := os.Getenv("REDIS_DB"); v != "" {
		db, err := strconv.Atoi(v)
		if err != nil || db < 0 {
			errs = append(errs, fmt.Errorf("REDIS_DB: invalid value %q", v))
		}
		e.RedisDB = db
	}
	if len(e.CookieSecret) < 32 {
		errs = append(errs, errors.New("COOKIE_SECRET: must be set and at least 32 characters"))
	}
	if v := os.Getenv("TRUSTED_PROXIES"); v != "" {
		for _, s := range strings.Split(v, ",") {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			p, err := parsePrefix(s)
			if err != nil {
				errs = append(errs, fmt.Errorf("TRUSTED_PROXIES: %w", err))
				continue
			}
			e.TrustedProxies = append(e.TrustedProxies, p)
		}
	}
	return e, errors.Join(errs...)
}

func parsePrefix(s string) (netip.Prefix, error) {
	if strings.Contains(s, "/") {
		return netip.ParsePrefix(s)
	}
	a, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Prefix{}, err
	}
	return netip.PrefixFrom(a, a.BitLen()), nil
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// Duration is a time.Duration that unmarshals from YAML strings like "10m".
type Duration time.Duration

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// WaitingPage customises what users see when they can't get in yet.
type WaitingPage struct {
	Title   string `yaml:"title"`
	Message string `yaml:"message"`
	// Status is the HTTP status for the built-in waiting page and for
	// turned-away API calls: 429 (default), 503 or 200. A Redis outage is
	// always 503.
	Status int `yaml:"status"`
	// RedirectURL, if set, sends waiting browsers to this page (302) instead
	// of the built-in one, adding position, eta_seconds, reason, site and
	// return (the URL to retry) as query parameters. It must not be on one of
	// the site's own hosts (that would loop).
	RedirectURL string `yaml:"redirect_url"`

	Redirect *url.URL `yaml:"-"`
}

// Site is one protected site.
type Site struct {
	ID              string      `yaml:"id"`
	Hosts           []string    `yaml:"hosts"`
	Upstream        string      `yaml:"upstream"`
	PreserveHost    *bool       `yaml:"preserve_host"` // default true
	MaxActive       int         `yaml:"max_active"`
	AdmitRatePerMin float64     `yaml:"admit_rate_per_min"` // 0 = no rate limit
	AdmitBurst      int         `yaml:"admit_burst"`
	Paused          bool        `yaml:"paused"` // hold everyone in the queue (no admissions)
	SessionIdleTTL  Duration    `yaml:"session_idle_ttl"`
	SessionMaxTTL   Duration    `yaml:"session_max_ttl"`
	QueueAbandonTTL Duration    `yaml:"queue_abandon_ttl"`
	WaitingPage     WaitingPage `yaml:"waiting_page"`

	UpstreamURL *url.URL `yaml:"-"`
}

// KeepHost reports whether the original Host header is sent upstream.
func (s Site) KeepHost() bool { return s.PreserveHost == nil || *s.PreserveHost }

type file struct {
	Sites []Site `yaml:"sites"`
}

var siteIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// MinAbandonTTL must comfortably exceed the waiting page's poll interval (~5s).
const MinAbandonTTL = 15 * time.Second

// LoadSites reads and validates the sites file.
func LoadSites(path string) ([]Site, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseSites(b)
}

// ParseSites parses and validates sites YAML, applying defaults.
func ParseSites(b []byte) ([]Site, error) {
	var f file
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("parse sites: %w", err)
	}
	if len(f.Sites) == 0 {
		return nil, errors.New("sites: at least one site is required")
	}
	var errs []error
	ids := map[string]bool{}
	hosts := map[string]string{}
	for i := range f.Sites {
		s := &f.Sites[i]
		applyDefaults(s)
		where := fmt.Sprintf("sites[%d] (%s)", i, s.ID)
		if !siteIDRe.MatchString(s.ID) {
			errs = append(errs, fmt.Errorf("%s: id must match %s", where, siteIDRe))
		}
		if ids[s.ID] {
			errs = append(errs, fmt.Errorf("%s: duplicate id", where))
		}
		ids[s.ID] = true
		if len(s.Hosts) == 0 {
			errs = append(errs, fmt.Errorf("%s: at least one host is required", where))
		}
		for j, h := range s.Hosts {
			h = NormalizeHost(h)
			s.Hosts[j] = h
			if h == "" {
				errs = append(errs, fmt.Errorf("%s: empty host", where))
				continue
			}
			if other, ok := hosts[h]; ok {
				errs = append(errs, fmt.Errorf("%s: host %q already used by site %q", where, h, other))
			}
			hosts[h] = s.ID
		}
		u, err := url.Parse(s.Upstream)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("%s: upstream must be an http(s) URL", where))
		}
		s.UpstreamURL = u
		switch s.WaitingPage.Status {
		case 200, 429, 503:
		default:
			errs = append(errs, fmt.Errorf("%s: waiting_page.status must be 429, 503 or 200", where))
		}
		if v := s.WaitingPage.RedirectURL; v != "" {
			ru, err := url.Parse(v)
			switch {
			case err != nil || (ru.Scheme != "http" && ru.Scheme != "https") || ru.Host == "":
				errs = append(errs, fmt.Errorf("%s: waiting_page.redirect_url must be an absolute http(s) URL", where))
			case slices.Contains(s.Hosts, NormalizeHost(ru.Host)):
				errs = append(errs, fmt.Errorf("%s: waiting_page.redirect_url must not be on the site's own host (redirect loop)", where))
			default:
				s.WaitingPage.Redirect = ru
			}
		}
		if s.MaxActive <= 0 {
			errs = append(errs, fmt.Errorf("%s: max_active must be > 0", where))
		}
		if s.AdmitRatePerMin < 0 {
			errs = append(errs, fmt.Errorf("%s: admit_rate_per_min must be >= 0", where))
		}
		if s.AdmitBurst < 1 {
			errs = append(errs, fmt.Errorf("%s: admit_burst must be >= 1", where))
		}
		if s.SessionIdleTTL <= 0 || s.SessionMaxTTL < s.SessionIdleTTL {
			errs = append(errs, fmt.Errorf("%s: need 0 < session_idle_ttl <= session_max_ttl", where))
		}
		if time.Duration(s.QueueAbandonTTL) < MinAbandonTTL {
			errs = append(errs, fmt.Errorf("%s: queue_abandon_ttl must be >= %s", where, MinAbandonTTL))
		}
	}
	return f.Sites, errors.Join(errs...)
}

func applyDefaults(s *Site) {
	if s.AdmitBurst == 0 {
		s.AdmitBurst = max(1, int(s.AdmitRatePerMin/6)) // ~10s worth of admissions
	}
	if s.SessionIdleTTL == 0 {
		s.SessionIdleTTL = Duration(10 * time.Minute)
	}
	if s.SessionMaxTTL == 0 {
		s.SessionMaxTTL = Duration(60 * time.Minute)
	}
	if s.QueueAbandonTTL == 0 {
		s.QueueAbandonTTL = Duration(60 * time.Second)
	}
	if s.WaitingPage.Status == 0 {
		s.WaitingPage.Status = 429
	}
	if s.WaitingPage.Title == "" {
		s.WaitingPage.Title = "You are in the queue"
	}
	if s.WaitingPage.Message == "" {
		s.WaitingPage.Message = "We are experiencing high demand. Please keep this page open; you will be let in automatically."
	}
}

// NormalizeHost lowercases a host and strips any port and trailing dot.
func NormalizeHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	if strings.HasPrefix(h, "[") { // [ipv6]:port
		if i := strings.Index(h, "]"); i > 0 {
			h = h[1:i]
		}
	} else if i := strings.LastIndexByte(h, ':'); i >= 0 && strings.Count(h, ":") == 1 {
		h = h[:i]
	}
	return strings.TrimSuffix(h, ".")
}
