package telemetry

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type APIMetrics struct {
	registry *prometheus.Registry

	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec
	HTTPInFlight        prometheus.Gauge
	CacheRequestsTotal  *prometheus.CounterVec

	OutboxPublishedTotal *prometheus.CounterVec
	OutboxFailuresTotal  *prometheus.CounterVec
	OutboxPendingEvents  prometheus.Gauge
}

func NewAPIMetrics() *APIMetrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m := &APIMetrics{
		registry: reg,
		HTTPRequestsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "campusslots",
				Subsystem: "http",
				Name:      "requests_total",
				Help:      "Total number of http requests handled by route, method and status code",
			},
			[]string{"method", "route", "status"},
		),
		HTTPRequestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "campusslots",
				Subsystem: "http",
				Name:      "request_duration_seconds",
				Help:      "HTTP request latency distribution in seconds.",
				Buckets:   []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
			},
			[]string{"method", "route"},
		),
		HTTPInFlight: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace: "campusslots",
				Subsystem: "http",
				Name:      "in_flight_requests",
				Help:      "Number of HTTP requests currently being processed.",
			},
		),
		CacheRequestsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "campusslots",
				Subsystem: "cache",
				Name:      "requests_total",
				Help:      "Total Redis cache operations by operation (get/set/invalidate) and result (hit/miss/error/ok).",
			},
			[]string{"operation", "result"},
		),
		OutboxPublishedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "campusslots",
				Subsystem: "outbox",
				Name:      "published_total",
				Help:      "Total outbox events successfully published to Kafka.",
			},
			[]string{"event_type"},
		),
		OutboxFailuresTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "campusslots",
				Subsystem: "outbox",
				Name:      "publish_failures_total",
				Help:      "Total outbox publish attempts that failed.",
			},
			[]string{"event_type"},
		),
		OutboxPendingEvents: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace: "campusslots",
				Subsystem: "outbox",
				Name:      "pending_events",
				Help:      "Current number of PENDING events waiting in outbox_events.",
			},
		),
	}
	reg.MustRegister(
		m.HTTPRequestsTotal,
		m.HTTPRequestDuration,
		m.HTTPInFlight,
		m.CacheRequestsTotal,
		m.OutboxPublishedTotal,
		m.OutboxFailuresTotal,
		m.OutboxPendingEvents,
	)
	return m
}

// Handler returns the http.Handler that serves Prometheus scrape requests on /metrics.
func (m *APIMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// WorkerMetrics holds all Prometheus collectors exposed by cmd/worker.
type WorkerMetrics struct {
	registry *prometheus.Registry

	EventsProcessedTotal *prometheus.CounterVec
	EventDuration        *prometheus.HistogramVec
}

func NewWorkerMetrics() *WorkerMetrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &WorkerMetrics{
		registry: reg,
		EventsProcessedTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "campusslots",
				Subsystem: "worker",
				Name:      "events_total",
				Help:      "Total Kafka events handled by event_type and outcome (processed/duplicate/poison_pill/error).",
			},
			[]string{"event_type", "outcome"},
		),
		EventDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "campusslots",
				Subsystem: "worker",
				Name:      "event_duration_seconds",
				Help:      "Worker event processing duration in seconds.",
				Buckets:   []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
			},
			[]string{"event_type"},
		),
	}

	reg.MustRegister(
		m.EventsProcessedTotal,
		m.EventDuration,
	)

	return m
}

func (m *WorkerMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
