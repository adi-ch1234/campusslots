package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	commitTimeout       = 5 * time.Second
	maxTransientRetries = 4
	initialRetryBackoff = 500 * time.Millisecond
)

// Message is a library-agnostic Kafka record passed to application handlers.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
}

type MessageHandler func(ctx context.Context, msg Message) error
type permanentError struct {
	err error
}

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// PermanentError marks a processing error as non-retryable (poison pill).
func PermanentError(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

func isPermanent(err error) bool {
	var pe permanentError
	return errors.As(err, &pe)
}

type Consumer struct {
	client *kgo.Client
	group  string
	topic  string
	logger *slog.Logger
}

func NewConsumer(brokers []string, group, topic string, logger *slog.Logger) (*Consumer, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("at least one kafka broker address is required")
	}
	if group == "" {
		return nil, fmt.Errorf("kafka consumer group is required")
	}
	if topic == "" {
		return nil, fmt.Errorf("kafka topic is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer client: %w", err)
	}

	return &Consumer{
		client: client,
		group:  group,
		topic:  topic,
		logger: logger,
	}, nil
}

// Run continuously polls Kafka, invokes handler, and manually commits each record's
// offset ONLY AFTER handler completes. Stops cleanly when ctx is cancelled.

func (c *Consumer) Run(ctx context.Context, handler MessageHandler) error {
	c.logger.Info("kafka consumer started",
		"group", c.group,
		"topic", c.topic,
	)
	for {
		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.logger.Info("kafka consumer stopped", "group", c.group)
			return nil
		}
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, context.Canceled) {
				return nil
			}
			c.logger.Error("kafka fetch error",
				"topic", fe.Topic,
				"partition", fe.Partition,
				"error", fe.Err,
			)
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			msg := recordToMessage(rec)
			if err := c.processWithRetry(ctx, msg, handler); err != nil {
				if errors.Is(err, context.Canceled) || ctx.Err() != nil {
					c.logger.Info("kafka consumer stopped during processing", "group", c.group)
					return nil
				}
				if isPermanent(err) {
					// Poison pill: retrying will never fix bad JSON or missing headers.
					// Log loudly (in production, route to a Dead Letter Topic) and commit
					// the offset so this partition is not blocked forever.
					c.logger.Error("skipping poison-pill kafka message (non-retryable)",
						"topic", msg.Topic,
						"partition", msg.Partition,
						"offset", msg.Offset,
						"error", err,
					)
				} else {
					// Transient failure persisted across all retries (e.g., Postgres hard down).
					// Do NOT commit the offset — return error so the worker exits and Kafka
					// redelivers this exact offset once infrastructure recovers.
					return fmt.Errorf("process topic %s partition %d offset %d: %w",
						msg.Topic, msg.Partition, msg.Offset, err)
				}
			}
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
			err := c.client.CommitRecords(commitCtx, rec)
			cancel()
			if err != nil {
				c.logger.Error("failed to commit kafka offset",
					"topic", msg.Topic,
					"partition", msg.Partition,
					"offset", msg.Offset,
					"error", err,
				)
				return fmt.Errorf("commit offset %d on partition %d: %w", msg.Offset, msg.Partition, err)
			}
		}
	}
}
func (c *Consumer) processWithRetry(ctx context.Context, msg Message, handler MessageHandler) error {
	backoff := initialRetryBackoff
	var lastErr error
	for attempt := 1; attempt <= maxTransientRetries; attempt++ {
		err := handler(ctx, msg)
		if err == nil {
			return nil
		}
		if isPermanent(err) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return err
		}

		lastErr = err
		if attempt == maxTransientRetries {
			break
		}
		c.logger.Warn("transient worker error; retrying message",
			"partition", msg.Partition,
			"offset", msg.Offset,
			"attempt", attempt,
			"retry_in", backoff.String(),
			"error", err,
		)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
	}
	return lastErr
}

// Close cleanly leaves the consumer group (triggering immediate partition reassignment)
// and closes broker connections.
func (c *Consumer) Close() {
	c.client.Close()
}

func recordToMessage(rec *kgo.Record) Message {
	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}

	return Message{
		Topic:     rec.Topic,
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   headers,
	}
}
