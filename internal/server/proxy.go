package server

import (
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"waitingroom/internal/site"
)

func defaultTransport() *http.Transport {
	return &http.Transport{
		Proxy:                 nil, // never use HTTP_PROXY env for upstreams
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

func (s *Server) newProxy(st *site.Site) *httputil.ReverseProxy {
	target := st.Cfg.UpstreamURL
	keepHost := st.Cfg.KeepHost()
	id := st.ID()
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			if keepHost {
				pr.Out.Host = pr.In.Host
			}
			s.setForwarded(pr)
			stripOwnCookies(pr.Out)
		},
		Transport:     s.Transport,
		FlushInterval: -1, // stream responses (SSE, long polling) immediately
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if errors.Is(err, r.Context().Err()) {
				return // client went away
			}
			s.Metrics.UpstreamErrors.WithLabelValues(id).Inc()
			s.Log.Warn("upstream error", "site", id, "err", err)
			w.WriteHeader(http.StatusBadGateway)
		},
	}
}

func (s *Server) proxy(w http.ResponseWriter, r *http.Request, st *site.Site) {
	rec := &statusRecorder{ResponseWriter: w}
	start := time.Now()
	s.proxies[st.ID()].ServeHTTP(rec, r)
	if rec.code == 0 {
		rec.code = http.StatusOK
	}
	s.Metrics.ProxyRequests.WithLabelValues(st.ID(), strconv.Itoa(rec.code/100)+"xx").Inc()
	s.Metrics.ProxyDuration.WithLabelValues(st.ID()).Observe(time.Since(start).Seconds())
}

// setForwarded sets X-Forwarded-* for the upstream. Values sent by a trusted
// proxy (nginx) are kept; from anyone else they are replaced.
func (s *Server) setForwarded(pr *httputil.ProxyRequest) {
	in, out := pr.In, pr.Out
	remote := remoteIP(in.RemoteAddr)
	trusted := s.trusted(remote)
	ip := remote.String()

	xff := ip
	if prior := in.Header.Get("X-Forwarded-For"); prior != "" && trusted {
		xff = prior + ", " + ip
	}
	out.Header.Set("X-Forwarded-For", xff)

	proto := "http"
	if in.TLS != nil {
		proto = "https"
	}
	host := in.Host
	if trusted {
		if v := in.Header.Get("X-Forwarded-Proto"); v != "" {
			proto = v
		}
		if v := in.Header.Get("X-Forwarded-Host"); v != "" {
			host = v
		}
		if v := in.Header.Get("X-Real-IP"); v != "" {
			out.Header.Set("X-Real-IP", v)
		}
	} else {
		out.Header.Set("X-Real-IP", ip)
	}
	out.Header.Set("X-Forwarded-Proto", proto)
	out.Header.Set("X-Forwarded-Host", host)
}

func (s *Server) isHTTPS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	return s.trusted(remoteIP(r.RemoteAddr)) && strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func (s *Server) trusted(a netip.Addr) bool {
	for _, p := range s.TrustedProxies {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

func remoteIP(addr string) netip.Addr {
	if ap, err := netip.ParseAddrPort(addr); err == nil {
		return ap.Addr().Unmap()
	}
	a, _ := netip.ParseAddr(addr)
	return a.Unmap()
}

// stripOwnCookies removes wr_* cookies so the upstream never sees them.
func stripOwnCookies(r *http.Request) {
	vals := r.Header.Values("Cookie")
	if len(vals) == 0 {
		return
	}
	var kept []string
	for _, v := range vals {
		for _, part := range strings.Split(v, ";") {
			part = strings.TrimSpace(part)
			if part == "" || strings.HasPrefix(part, "wr_") {
				continue
			}
			kept = append(kept, part)
		}
	}
	r.Header.Del("Cookie")
	if len(kept) > 0 {
		r.Header.Set("Cookie", strings.Join(kept, "; "))
	}
}

// statusRecorder captures the status code. Unwrap lets http.ResponseController
// reach Flush/Hijack on the real writer (streaming and WebSocket upgrades).
type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
