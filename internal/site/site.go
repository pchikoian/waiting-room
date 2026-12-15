// Package site maps request hosts to sites and holds each site's effective
// limits (file config merged with runtime overrides from Redis).
package site

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"waitingroom/internal/config"
	"waitingroom/internal/store"
)

// Site is one protected site.
type Site struct {
	Cfg       config.Site
	overrides atomic.Pointer[store.Overrides]
}

// ID returns the site id.
func (s *Site) ID() string { return s.Cfg.ID }

// Overrides returns the current runtime overrides (zero value if none).
func (s *Site) Overrides() store.Overrides {
	if o := s.overrides.Load(); o != nil {
		return *o
	}
	return store.Overrides{}
}

// SetOverrides replaces the locally cached runtime overrides.
func (s *Site) SetOverrides(o store.Overrides) { s.overrides.Store(&o) }

// Limits returns the effective limits.
func (s *Site) Limits() store.Limits {
	l := store.Limits{
		MaxActive:       s.Cfg.MaxActive,
		AdmitRatePerMin: s.Cfg.AdmitRatePerMin,
		AdmitBurst:      s.Cfg.AdmitBurst,
	}
	o := s.Overrides()
	if o.MaxActive != nil {
		l.MaxActive = *o.MaxActive
	}
	if o.AdmitRatePerMin != nil {
		l.AdmitRatePerMin = *o.AdmitRatePerMin
	}
	if o.AdmitBurst != nil {
		l.AdmitBurst = *o.AdmitBurst
	}
	if o.Paused != nil {
		l.Paused = *o.Paused
	}
	return l
}

// Params returns what the store scripts need for this site.
func (s *Site) Params() store.Params {
	return store.Params{
		Limits:     s.Limits(),
		IdleTTL:    time.Duration(s.Cfg.SessionIdleTTL),
		MaxTTL:     time.Duration(s.Cfg.SessionMaxTTL),
		AbandonTTL: time.Duration(s.Cfg.QueueAbandonTTL),
	}
}

// Registry looks sites up by host or id.
type Registry struct {
	byHost map[string]*Site
	byID   map[string]*Site
	all    []*Site
}

// NewRegistry builds a registry from validated site configs.
func NewRegistry(cfgs []config.Site) *Registry {
	r := &Registry{byHost: map[string]*Site{}, byID: map[string]*Site{}}
	for _, c := range cfgs {
		s := &Site{Cfg: c}
		r.all = append(r.all, s)
		r.byID[c.ID] = s
		for _, h := range c.Hosts {
			r.byHost[h] = s
		}
	}
	return r
}

// ByHost returns the site for a request Host header, or nil.
func (r *Registry) ByHost(host string) *Site { return r.byHost[config.NormalizeHost(host)] }

// ByID returns the site with the given id, or nil.
func (r *Registry) ByID(id string) *Site { return r.byID[id] }

// All returns every site in config order.
func (r *Registry) All() []*Site { return r.all }

// Loader loads a site's overrides (store.Store.GetOverrides).
type Loader func(ctx context.Context, site string) (store.Overrides, error)

// Refresh loads overrides for all sites once.
func (r *Registry) Refresh(ctx context.Context, load Loader) error {
	var firstErr error
	for _, s := range r.all {
		o, err := load(ctx, s.ID())
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue // keep the last known overrides
		}
		s.SetOverrides(o)
	}
	return firstErr
}

// RefreshLoop calls Refresh every interval until ctx is done, so admin
// changes made on any instance reach this one.
func (r *Registry) RefreshLoop(ctx context.Context, load Loader, every time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rctx, cancel := context.WithTimeout(ctx, every)
			if err := r.Refresh(rctx, load); err != nil {
				log.Warn("refresh overrides failed", "err", err)
			}
			cancel()
		}
	}
}
