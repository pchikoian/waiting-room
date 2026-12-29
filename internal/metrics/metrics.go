// Package metrics defines the waiting room's Prometheus metrics.
package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const ns = "waiting_room"

// Metrics holds all collectors. Labels are low-cardinality only: never
// paths, users, sessions or tickets.
type Metrics struct {
	Registry *prometheus.Registry

	Admitted            *prometheus.CounterVec   // site, via=direct|queue
	Enqueued            *prometheus.CounterVec   // site
	Abandoned           *prometheus.CounterVec   // site
	SessionsExpired     *prometheus.CounterVec   // site
	SessionEarlyExpires *prometheus.CounterVec   // site
	Wait                *prometheus.HistogramVec // site
	ProxyRequests       *prometheus.CounterVec   // site, code=2xx..5xx
	ProxyDuration       *prometheus.HistogramVec // site
	UpstreamErrors      *prometheus.CounterVec   // site
	Rejected            *prometheus.CounterVec   // site, reason=queued|full|paused|unavailable|unknown_host
	RedisErrors         *prometheus.CounterVec   // op
	RedisDuration       *prometheus.HistogramVec // op
}

// New creates and registers all metrics, plus Go runtime and process collectors.
func New() *Metrics {
	r := prometheus.NewRegistry()
	f := func(c prometheus.Collector) { r.MustRegister(c) }
	m := &Metrics{
		Registry: r,
		Admitted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "admitted_total", Help: "Users admitted to the site.",
		}, []string{"site", "via"}),
		Enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "enqueued_total", Help: "Users who had to join the queue.",
		}, []string{"site"}),
		Abandoned: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "abandoned_total", Help: "Queue tickets dropped because the user stopped polling.",
		}, []string{"site"}),
		SessionsExpired: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "sessions_expired_total", Help: "Active sessions that expired, freeing a slot.",
		}, []string{"site"}),
		SessionEarlyExpires: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "session_early_expires_total", Help: "Active sessions shortened or expired early by a URL expire rule.",
		}, []string{"site"}),
		Wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "wait_seconds", Help: "Time from joining the queue to admission.",
			Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200},
		}, []string{"site"}),
		ProxyRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "proxy_requests_total", Help: "Requests proxied to the upstream, by status class.",
		}, []string{"site", "code"}),
		ProxyDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "proxy_duration_seconds", Help: "Upstream response time.",
			Buckets: prometheus.DefBuckets,
		}, []string{"site"}),
		UpstreamErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "upstream_errors_total", Help: "Upstream unreachable or failed (proxy errors).",
		}, []string{"site"}),
		Rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "rejected_total", Help: "Requests served the waiting page or an error instead of being proxied.",
		}, []string{"site", "reason"}),
		RedisErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Name: "redis_errors_total", Help: "Failed Redis calls.",
		}, []string{"op"}),
		RedisDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Name: "redis_duration_seconds", Help: "Redis call latency.",
			Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1},
		}, []string{"op"}),
	}
	for _, c := range []prometheus.Collector{
		m.Admitted, m.Enqueued, m.Abandoned, m.SessionsExpired, m.SessionEarlyExpires, m.Wait, m.ProxyRequests,
		m.ProxyDuration, m.UpstreamErrors, m.Rejected, m.RedisErrors, m.RedisDuration,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	} {
		f(c)
	}
	return m
}

// InitSite creates a site's counters at zero, so rate() works from the start.
func (m *Metrics) InitSite(site string) {
	m.Admitted.WithLabelValues(site, "direct")
	m.Admitted.WithLabelValues(site, "queue")
	m.Enqueued.WithLabelValues(site)
	m.Abandoned.WithLabelValues(site)
	m.SessionsExpired.WithLabelValues(site)
	m.SessionEarlyExpires.WithLabelValues(site)
	m.UpstreamErrors.WithLabelValues(site)
	for _, r := range []string{"queued", "full", "paused", "unavailable"} {
		m.Rejected.WithLabelValues(site, r)
	}
}

// ObserveRedis implements store.Observer.
func (m *Metrics) ObserveRedis(op string, d time.Duration, err error) {
	m.RedisDuration.WithLabelValues(op).Observe(d.Seconds())
	if err != nil {
		m.RedisErrors.WithLabelValues(op).Inc()
	}
}

// SiteSnapshot is one site's gauge values at scrape time.
type SiteSnapshot struct {
	Site            string
	Active, Queued  int64
	StatsOK         bool // false if Redis could not be read
	MaxActive       int
	AdmitRatePerMin float64
	Paused          bool
}

// SnapshotFunc returns current values for all sites.
type SnapshotFunc func(ctx context.Context) []SiteSnapshot

// RegisterSiteGauges registers gauges read at scrape time. Results are cached
// for ttl so frequent scrapes don't load Redis.
func (m *Metrics) RegisterSiteGauges(fn SnapshotFunc, ttl time.Duration) {
	m.Registry.MustRegister(&siteCollector{fn: fn, ttl: ttl})
}

var (
	descActive    = prometheus.NewDesc(ns+"_active_sessions", "Users currently admitted (same value on every instance: use max by (site)).", []string{"site"}, nil)
	descQueue     = prometheus.NewDesc(ns+"_queue_length", "Users waiting in the queue (same value on every instance: use max by (site)).", []string{"site"}, nil)
	descMaxActive = prometheus.NewDesc(ns+"_max_active", "Max active users (from the sites file).", []string{"site"}, nil)
	descRate      = prometheus.NewDesc(ns+"_admit_rate_per_min", "Effective admission rate (0 = unlimited).", []string{"site"}, nil)
	descPaused    = prometheus.NewDesc(ns+"_paused", "1 if admission is paused.", []string{"site"}, nil)
)

type siteCollector struct {
	fn  SnapshotFunc
	ttl time.Duration

	mu   sync.Mutex
	at   time.Time
	last []SiteSnapshot
}

func (c *siteCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descActive, descQueue, descMaxActive, descRate, descPaused} {
		ch <- d
	}
}

func (c *siteCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	if time.Since(c.at) > c.ttl || c.last == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		c.last = c.fn(ctx)
		cancel()
		c.at = time.Now()
	}
	snaps := c.last
	c.mu.Unlock()

	for _, s := range snaps {
		if s.StatsOK {
			ch <- prometheus.MustNewConstMetric(descActive, prometheus.GaugeValue, float64(s.Active), s.Site)
			ch <- prometheus.MustNewConstMetric(descQueue, prometheus.GaugeValue, float64(s.Queued), s.Site)
		}
		ch <- prometheus.MustNewConstMetric(descMaxActive, prometheus.GaugeValue, float64(s.MaxActive), s.Site)
		ch <- prometheus.MustNewConstMetric(descRate, prometheus.GaugeValue, s.AdmitRatePerMin, s.Site)
		paused := 0.0
		if s.Paused {
			paused = 1
		}
		ch <- prometheus.MustNewConstMetric(descPaused, prometheus.GaugeValue, paused, s.Site)
	}
}
