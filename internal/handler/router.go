package handler

import (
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

	// Middleware chain: Request -> RequestLogger -> Recover -> Timeout -> mux
	var h http.Handler = mux
	h = Timeout(requestTimeout, h)
	h = Recover(logger, h)
	h = RequestLogger(logger, h)

	return h
}
