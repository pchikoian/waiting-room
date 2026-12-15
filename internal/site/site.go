// Package site maps request hosts to sites. The sites file is the only
// source of truth for every site's settings.
package site

import (
	"time"

	"waitingroom/internal/config"
	"waitingroom/internal/store"
)

// Site is one protected site.
type Site struct {
	Cfg config.Site
}

// ID returns the site id.
func (s *Site) ID() string { return s.Cfg.ID }

// Limits returns the site's admission limits.
func (s *Site) Limits() store.Limits {
	return store.Limits{
		MaxActive:       s.Cfg.MaxActive,
		AdmitRatePerMin: s.Cfg.AdmitRatePerMin,
		AdmitBurst:      s.Cfg.AdmitBurst,
		Paused:          s.Cfg.Paused,
	}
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
