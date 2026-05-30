// Command nano-research is the HTTP service for the autonomous research
// pipeline (NanoResearch — arXiv 2605.10813 + OpenRaiser/NanoResearch).
// It owns evo.research_runs and evo.research_artifacts, kicks off the
// 9-stage Temporal workflow on the "nano-research" task queue, and
// exposes /v1/nano/runs to the deepresearch SPA.
//
// Configuration (env vars):
//
//	NANO_RESEARCH_PORT          — listen port (default 7378); also serves /metrics
//	NANO_RESEARCH_DSN           — postgres DSN (shared evo DB)
//	NANO_RESEARCH_WORKSPACE     — root for per-run workspaces (default /var/lib/nano-research)
//	NANO_RESEARCH_PPROF_PORT    — pprof + /metrics side port (default 7379, "" disables)
//	NANO_RESEARCH_LOG_LEVEL     — logrus level (default "info")
//	TEMPORAL_ADDRESS            — temporal frontend (default localhost:7233)
//	TEMPORAL_NAMESPACE          — namespace (default default)
//
// Stateless except for the workspace dir + postgres; graceful shutdown
// drains in-flight HTTP requests on SIGTERM/SIGINT.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/routes"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "nano-research: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	logger := newLogger()
	port := envOr("NANO_RESEARCH_PORT", "7378")
	dsn := os.Getenv("NANO_RESEARCH_DSN")
	if dsn == "" {
		return errors.New("NANO_RESEARCH_DSN is required")
	}
	workspaceRoot := envOr("NANO_RESEARCH_WORKSPACE", "/var/lib/nano-research")
	temporalAddr := envOr("TEMPORAL_ADDRESS", "localhost:7233")
	temporalNS := envOr("TEMPORAL_NAMESPACE", "default")

	if err := os.MkdirAll(workspaceRoot, 0o755); err != nil {
		return fmt.Errorf("ensure workspace root: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := store.DialPostgres(ctx, dsn)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()
	logger.WithField("workspace_root", workspaceRoot).Info("postgres pool ready")

	tc, err := client.Dial(client.Options{HostPort: temporalAddr, Namespace: temporalNS})
	if err != nil {
		return fmt.Errorf("temporal dial: %w", err)
	}
	defer tc.Close()
	logger.WithFields(logrus.Fields{"addr": temporalAddr, "ns": temporalNS}).Info("temporal client ready")

	metricsReg := prometheus.NewRegistry()

	r := mux.NewRouter()
	routes.RegisterHealth(r, pool, logger)
	routes.RegisterRuns(r, routes.RunsConfig{
		Pool: pool, Temporal: tc, WorkspaceRoot: workspaceRoot, Logger: logger,
	})
	routes.RegisterArtifacts(r, pool, workspaceRoot, logger)
	routes.RegisterTraces(r, pool, logger)
	routes.RegisterEvents(r, pool, logger)
	routes.RegisterCorrect(r, pool, logger)

	// Expose /metrics on the PUBLIC service port too, not only the pprof
	// side-port. Prometheus scrape configs that already reach the service
	// on 7378 (for /healthz) can then pull metrics from the same port
	// without also having to reach the 7379 pprof port — which is commonly
	// firewalled or simply not published in the container deployments.
	// The pprof side-port keeps its own /metrics handler below, so any
	// scraper already pointed at 7379 is unaffected.
	r.Handle("/metrics", promhttp.HandlerFor(metricsReg, promhttp.HandlerOpts{Registry: metricsReg}))

	pprofPort := envOr("NANO_RESEARCH_PPROF_PORT", "7379")
	var pprofSrv *http.Server
	if pprofPort != "" {
		mp := http.NewServeMux()
		mp.Handle("/metrics", promhttp.HandlerFor(metricsReg, promhttp.HandlerOpts{Registry: metricsReg}))
		mp.Handle("/debug/pprof/", http.DefaultServeMux)
		pprofSrv = &http.Server{Addr: ":" + pprofPort, Handler: mp, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			logger.WithField("addr", pprofSrv.Addr).Info("pprof + /metrics listening")
			if err := pprofSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.WithError(err).Warn("pprof listener failed")
			}
		}()
	}

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		logger.WithField("addr", srv.Addr).Info("nano-research listening")
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("listen: %w", err)
		}
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received; draining")
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer shutCancel()
		if pprofSrv != nil {
			_ = pprofSrv.Shutdown(shutCtx)
		}
		if err := srv.Shutdown(shutCtx); err != nil {
			logger.WithError(err).Warn("graceful shutdown timed out")
			return fmt.Errorf("shutdown: %w", err)
		}
		logger.Info("nano-research stopped")
		return nil
	}
}

func newLogger() *logrus.Logger {
	lg := logrus.New()
	if lvl, err := logrus.ParseLevel(envOr("NANO_RESEARCH_LOG_LEVEL", "info")); err == nil {
		lg.SetLevel(lvl)
	}
	return lg
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
