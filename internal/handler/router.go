package handler

import (
	"github.com/adi-ch1234/campusslots/internal/telemetry"
	"log/slog"
	"net/http"
	"time"
)

func NewRouter(
	logger *slog.Logger,
	requestTimeout time.Duration,
	health *HealthHandler,
	workshops *WorkshopHandler,
	registrations *RegistrationHandler,
	metrics *telemetry.APIMetrics,
) http.Handler {
	mux := http.NewServeMux()

	// Operational probes
	mux.HandleFunc("GET /healthz", health.Healthz)
	mux.HandleFunc("GET /readyz", health.Readyz)

	// Workshop endpoints
	mux.HandleFunc("GET /v1/workshops", workshops.List)
	mux.HandleFunc("GET /v1/workshops/{id}", workshops.GetByID)
	mux.HandleFunc("POST /v1/workshops", workshops.Create)

	// Registration endpoints
	mux.HandleFunc("POST /v1/registrations", registrations.Register)
	mux.HandleFunc("GET /v1/students/{id}/registrations", registrations.ListByStudent)
	mux.HandleFunc("DELETE /v1/registrations/{id}", registrations.Cancel)

	//metrics part
	if metrics != nil {
		mux.Handle("GET /metrics", metrics.Handler())
	}
	// Middleware chain: Request -> RequestLogger -> Recover -> Timeout -> mux
	var h http.Handler = mux
	h = Timeout(requestTimeout, h)
	h = Recover(logger, h)
	h = RequestLogger(logger, h)
	h = metricsMiddleware(metrics, mux)(h)
	return h
}
