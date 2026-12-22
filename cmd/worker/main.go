package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/adi-ch1234/campusslots/internal/config"
	"github.com/adi-ch1234/campusslots/internal/database"
	"github.com/adi-ch1234/campusslots/internal/domain"
	"github.com/adi-ch1234/campusslots/internal/kafka"
	"github.com/adi-ch1234/campusslots/internal/repository"
	"github.com/adi-ch1234/campusslots/internal/telemetry"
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
		eventID := msg.Headers["event_id"]
		eventType := msg.Headers["event_type"]
		if eventID == "" || eventType == "" {
			return kafka.PermanentError(fmt.Errorf("missing required headers: event_id=%q event_type=%q", eventID, eventType))
		}

		var payload domain.RegistrationEventPayload
		if err := json.Unmarshal(msg.Value, &payload); err != nil {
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
			// Return unwrapped error so Consumer treats DB failures as transient and retries.
			return err
		}

		if !processed {
			logger.Info("skipped duplicate registration event",
				"event_id", eventID,
				"event_type", eventType,
				"registration_id", payload.RegistrationID,
				"partition", msg.Partition,
				"offset", msg.Offset,
			)
			return nil
		}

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
