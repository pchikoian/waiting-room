package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"time"

	"waitingroom/internal/metrics"
	"waitingroom/internal/site"
	"waitingroom/internal/store"
)

// Admin API, served only on the internal listener (never through nginx).
func (s *Server) adminRoutes(mux *http.ServeMux) {
	a := func(h func(http.ResponseWriter, *http.Request)) http.Handler { return s.auth(http.HandlerFunc(h)) }
	mux.Handle("GET /__wr/admin/sites", a(s.adminListSites))
	mux.Handle("GET /__wr/admin/sites/{site}/stats", a(s.withSite(s.adminStats)))
	mux.Handle("GET /__wr/admin/sites/{site}/config", a(s.withSite(s.adminGetConfig)))
	mux.Handle("PUT /__wr/admin/sites/{site}/config", a(s.withSite(s.adminPutConfig)))
	mux.Handle("DELETE /__wr/admin/sites/{site}/config", a(s.withSite(s.adminDeleteConfig)))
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
	Site      string          `json:"site"`
	Hosts     []string        `json:"hosts"`
	Active    int64           `json:"active"`
	Queued    int64           `json:"queued"`
	Limits    store.Limits    `json:"limits"`
	Overrides store.Overrides `json:"overrides"`
}

func (s *Server) stats(ctx context.Context, st *site.Site) (siteStats, error) {
	active, queued, err := s.Store.Stats(ctx, st.ID())
	return siteStats{
		Site: st.ID(), Hosts: st.Cfg.Hosts, Active: active, Queued: queued,
		Limits: st.Limits(), Overrides: st.Overrides(),
	}, err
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

func (s *Server) adminGetConfig(w http.ResponseWriter, r *http.Request, st *site.Site) {
	writeJSON(w, http.StatusOK, map[string]any{"limits": st.Limits(), "overrides": st.Overrides()})
}

// adminPutConfig merges the given fields into the site's overrides.
func (s *Server) adminPutConfig(w http.ResponseWriter, r *http.Request, st *site.Site) {
	var o store.Overrides
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&o); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := o.Validate(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.Store.SetOverrides(r.Context(), st.ID(), o); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	s.reloadOverrides(r.Context(), st)
	s.Log.Info("site config changed", "site", st.ID(), "limits", st.Limits())
	s.adminGetConfig(w, r, st)
}

func (s *Server) adminDeleteConfig(w http.ResponseWriter, r *http.Request, st *site.Site) {
	if err := s.Store.ClearOverrides(r.Context(), st.ID()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	st.SetOverrides(store.Overrides{})
	s.Log.Info("site config reset", "site", st.ID())
	s.adminGetConfig(w, r, st)
}

func (s *Server) reloadOverrides(ctx context.Context, st *site.Site) {
	if o, err := s.Store.GetOverrides(ctx, st.ID()); err == nil {
		st.SetOverrides(o)
	}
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
