package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/adi-ch1234/campusslots/internal/config"
	"github.com/adi-ch1234/campusslots/internal/database"
	"github.com/adi-ch1234/campusslots/internal/domain"
	"github.com/adi-ch1234/campusslots/internal/kafka"
	"github.com/adi-ch1234/campusslots/internal/repository"
	"github.com/adi-ch1234/campusslots/internal/telemetry"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "worker error: %v\n", err)
		os.Exit(1)
	}
}
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	logger := telemetry.NewLogger(cfg.AppEnv, cfg.LogLevel)
	workerMetrics := telemetry.NewWorkerMetrics()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// 1. Connect to PostgreSQL
	pgPool, err := database.NewPostgresPool(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("failed to connect to postgres", "error", err)
		return err
	}
	defer pgPool.Close()
	logger.Info("worker connected to postgres")

	workerRepo := repository.NewWorkerRepository(pgPool)

	//here i am doing the metrics part
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", workerMetrics.Handler())
	metricsMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	metricsMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pgPool.Ping(pingCtx); err != nil {
			http.Error(w, "database unavailable\n", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	metricsSrv := &http.Server{
		Addr:              cfg.WorkerMetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("worker metrics server listening", "addr", cfg.WorkerMetricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("worker metrics server failed", "error", err)
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
			logger.Warn("worker metrics server shutdown error", "error", err)
		}
	}()

	// 2. Connect to Kafka consumer group (manual offset commits)
	consumer, err := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaConsumerGroup,
		cfg.KafkaRegistrationTopic,
		logger,
	)
	if err != nil {
		logger.Error("failed to initialize kafka consumer", "error", err)
		return err
	}
	defer consumer.Close()
	// 3. Define the per-message idempotent processing handler
	handleMessage := func(msgCtx context.Context, msg kafka.Message) error {
		start := time.Now()
		eventID := msg.Headers["event_id"]
		eventType := msg.Headers["event_type"]
		metricEventType := eventType
		if metricEventType == "" {
			metricEventType = "unknown"
		}
		defer func() {
			workerMetrics.EventDuration.WithLabelValues(metricEventType).Observe(time.Since(start).Seconds())
		}()
		if eventID == "" || eventType == "" {
			workerMetrics.EventsProcessedTotal.WithLabelValues(metricEventType, "poison_pill").Inc()
			return kafka.PermanentError(fmt.Errorf("missing required headers: event_id=%q event_type=%q", eventID, eventType))
		}

		var payload domain.RegistrationEventPayload
		if err := json.Unmarshal(msg.Value, &payload); err != nil {
			workerMetrics.EventsProcessedTotal.WithLabelValues(metricEventType, "poison_pill").Inc()
			return kafka.PermanentError(fmt.Errorf("unmarshal registration event payload: %w", err))
		}

		processed, err := workerRepo.ProcessRegistrationEvent(
			msgCtx,
			cfg.KafkaConsumerGroup,
			eventID,
			eventType,
			payload,
		)
		if err != nil {
			workerMetrics.EventsProcessedTotal.WithLabelValues(metricEventType, "error").Inc()
			// Return unwrapped error so Consumer treats DB failures as transient and retries.
			return err
		}

		if !processed {
			workerMetrics.EventsProcessedTotal.WithLabelValues(metricEventType, "duplicate").Inc()
			logger.Info("skipped duplicate registration event",
				"event_id", eventID,
				"event_type", eventType,
				"registration_id", payload.RegistrationID,
				"partition", msg.Partition,
				"offset", msg.Offset,
			)
			return nil
		}
		workerMetrics.EventsProcessedTotal.WithLabelValues(metricEventType, "processed").Inc()
		logger.Info("processed registration event",
			"event_id", eventID,
			"event_type", eventType,
			"registration_id", payload.RegistrationID,
			"workshop_id", payload.WorkshopID,
			"student_id", payload.StudentID,
			"partition", msg.Partition,
			"offset", msg.Offset,
		)
		return nil
	}

	// 4. Block consuming until Ctrl+C / SIGTERM or unrecoverable error
	if err := consumer.Run(ctx, handleMessage); err != nil {
		return err
	}

	logger.Info("worker stopped cleanly")
	return nil
}
