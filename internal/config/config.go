package config

import (
	"errors"
	"fmt"
	"github.com/joho/godotenv"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppEnv                 string
	LogLevel               string
	HTTPAddr               string
	DatabaseURL            string
	RedisAddr              string
	RequestTimeout         time.Duration
	KafkaBrokers           []string
	KafkaRegistrationTopic string
	OutboxPollInterval     time.Duration
	OutboxBatchSize        int
	KafkaConsumerGroup     string
	WorkerMetricsAddr      string
}

func Load() (Config, error) {
	_ = godotenv.Load()
	timeout, err := getEnvDuration("REQUEST_TIMEOUT", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	kafkaBrokersRaw := getEnv("KAFKA_BROKERS", "127.0.0.1:9092")
	kafkaBrokers := splitCSV(kafkaBrokersRaw)
	if len(kafkaBrokers) == 0 {
		return Config{}, fmt.Errorf("KAFKA_BROKERS must contain at least one broker address")
	}
	outboxPollInterval, err := parseDurationEnv("OUTBOX_POLL_INTERVAL", time.Second)
	if err != nil {
		return Config{}, err
	}
	outboxBatchSize, err := parsePositiveIntEnv("OUTBOX_BATCH_SIZE", 50)
	if err != nil {
		return Config{}, err
	}
	cfg := Config{
		AppEnv:                 strings.ToLower(getEnv("APP_ENV", "development")),
		LogLevel:               strings.ToUpper(getEnv("LOG_LEVEL", "INFO")),
		HTTPAddr:               getEnv("HTTP_ADDR", "127.0.0.1:8080"),
		DatabaseURL:            os.Getenv("DATABASE_URL"),
		RedisAddr:              getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		KafkaBrokers:           kafkaBrokers,
		KafkaRegistrationTopic: getEnv("KAFKA_REGISTRATION_TOPIC", "registration.events"),
		OutboxPollInterval:     outboxPollInterval,
		OutboxBatchSize:        outboxBatchSize,
		RequestTimeout:         timeout,
		KafkaConsumerGroup:     getEnv("KAFKA_CONSUMER_GROUP", "campusslots-notification-worker"),
		WorkerMetricsAddr:      getEnv("WORKER_METRICS_ADDR", ":8081"),
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}
func (c Config) validate() error {
	if c.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	if c.RedisAddr == "" {
		return errors.New("REDIS_ADDR is required")
	}
	if c.RequestTimeout <= 0 {
		return errors.New("REQUEST_TIMEOUT must be greater than 0")
	}
	if c.AppEnv != "development" && c.AppEnv != "production" {
		return fmt.Errorf("APP_ENV must be 'development' or 'production', got %q", c.AppEnv)
	}
	return nil
}
func getEnv(key, fallback string) string {
	if val := strings.TrimSpace(os.Getenv(key)); val != "" {
		return val
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid duration for %s (%q): %w", key, raw, err)
	}
	return d, nil
}
func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
func parseDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration (e.g. 500ms, 1s): %q", key, raw)
	}
	return d, nil
}

func parsePositiveIntEnv(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer: %q", key, raw)
	}
	return v, nil
}
