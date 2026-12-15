// Command waiting-room is a multi-site virtual waiting room that sits between
// nginx and the ticket systems it protects.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"waitingroom/internal/config"
	"waitingroom/internal/metrics"
	"waitingroom/internal/server"
	"waitingroom/internal/site"
	"waitingroom/internal/store"
	"waitingroom/internal/token"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

// run serves until ctx is cancelled, then shuts down gracefully.
func run(ctx context.Context, log *slog.Logger) error {
	env, err := config.LoadEnv()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	sites, err := config.LoadSites(env.ConfigFile)
	if err != nil {
		return fmt.Errorf("sites: %w", err)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: env.RedisAddr, Password: env.RedisPassword, DB: env.RedisDB,
		DialTimeout: 2 * time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
		PoolSize: 200,
	})
	defer rdb.Close()

	m := metrics.New()
	st := store.New(rdb, m)
	reg := site.NewRegistry(sites)

	// Load runtime overrides before serving; continue without them if Redis is down.
	if err := reg.Refresh(ctx, st.GetOverrides); err != nil {
		log.Warn("initial overrides load failed", "err", err)
	}
	go reg.RefreshLoop(ctx, st.GetOverrides, 2*time.Second, log)

	srv := server.New(server.Options{
		Registry: reg, Store: st, Signer: token.NewSigner(env.CookieSecret), Metrics: m,
		Log: log, AdminToken: env.AdminToken, TrustedProxies: env.TrustedProxies,
	})
	m.RegisterSiteGauges(srv.Snapshot, server.SnapshotTTL)

	public := &http.Server{
		Addr: env.ListenAddr, Handler: srv.Public(),
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second,
	}
	internal := &http.Server{
		Addr: env.MetricsAddr, Handler: srv.Internal(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second,
	}

	errc := make(chan error, 2)
	for _, hs := range []*http.Server{public, internal} {
		go func() {
			if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("listen %s: %w", hs.Addr, err)
			}
		}()
	}
	ids := make([]string, 0, len(sites))
	for _, s := range sites {
		ids = append(ids, s.ID)
	}
	log.Info("waiting room started", "listen", env.ListenAddr, "internal", env.MetricsAddr,
		"sites", ids, "admin_api", env.AdminToken != "")

	select {
	case <-ctx.Done():
	case err := <-errc:
		return err
	}
	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return errors.Join(public.Shutdown(sctx), internal.Shutdown(sctx))
}
