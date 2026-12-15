package server

import (
	"context"
	"crypto/subtle"
	"net/http"
	"time"

	"waitingroom/internal/metrics"
	"waitingroom/internal/site"
	"waitingroom/internal/store"
)

// Read-only admin API, served only on the internal listener (never through
// nginx). Settings can't be changed here: the sites file is the only source
// of truth.
func (s *Server) adminRoutes(mux *http.ServeMux) {
	a := func(h func(http.ResponseWriter, *http.Request)) http.Handler { return s.auth(http.HandlerFunc(h)) }
	mux.Handle("GET /__wr/admin/sites", a(s.adminListSites))
	mux.Handle("GET /__wr/admin/sites/{site}/stats", a(s.withSite(s.adminStats)))
}

func (s *Server) auth(next http.Handler) http.Handler {
	want := []byte("Bearer " + s.AdminToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withSite(h func(http.ResponseWriter, *http.Request, *site.Site)) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		st := s.Registry.ByID(r.PathValue("site"))
		if st == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown site"})
			return
		}
		h(w, r, st)
	}
}

type siteStats struct {
	Site   string       `json:"site"`
	Hosts  []string     `json:"hosts"`
	Active int64        `json:"active"`
	Queued int64        `json:"queued"`
	Limits store.Limits `json:"limits"`
}

func (s *Server) stats(ctx context.Context, st *site.Site) (siteStats, error) {
	active, queued, err := s.Store.Stats(ctx, st.ID())
	return siteStats{Site: st.ID(), Hosts: st.Cfg.Hosts, Active: active, Queued: queued, Limits: st.Limits()}, err
}

func (s *Server) adminListSites(w http.ResponseWriter, r *http.Request) {
	out := []siteStats{}
	for _, st := range s.Registry.All() {
		v, err := s.stats(r.Context(), st)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) adminStats(w http.ResponseWriter, r *http.Request, st *site.Site) {
	v, err := s.stats(r.Context(), st)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// Snapshot returns gauge values for all sites (for metrics.RegisterSiteGauges).
func (s *Server) Snapshot(ctx context.Context) []metrics.SiteSnapshot {
	out := make([]metrics.SiteSnapshot, 0, len(s.Registry.All()))
	for _, st := range s.Registry.All() {
		l := st.Limits()
		snap := metrics.SiteSnapshot{Site: st.ID(), MaxActive: l.MaxActive, AdmitRatePerMin: l.AdmitRatePerMin, Paused: l.Paused}
		if a, q, err := s.Store.Stats(ctx, st.ID()); err == nil {
			snap.Active, snap.Queued, snap.StatsOK = a, q, true
		}
		out = append(out, snap)
	}
	return out
}

// SnapshotTTL is how long scrape-time Redis reads are cached.
const SnapshotTTL = 5 * time.Second
