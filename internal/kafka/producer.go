package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const produceTimeout = 5 * time.Second

type Producer struct {
	client *kgo.Client
}

func NewProducer(brokers []string) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("at least one kafka broker address is required")
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(produceTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer client: %w", err)
	}

	return &Producer{client: client}, nil
}
func (p *Producer) Publish(ctx context.Context, topic string, key, value []byte, headers map[string]string) error {
	recordHeaders := make([]kgo.RecordHeader, 0, len(headers))
	for k, v := range headers {
		recordHeaders = append(recordHeaders, kgo.RecordHeader{
			Key:   k,
			Value: []byte(v),
		})
	}
	record := &kgo.Record{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: recordHeaders,
	}
	pubCtx, cancel := context.WithTimeout(ctx, produceTimeout)
	defer cancel()

	if err := p.client.ProduceSync(pubCtx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce to topic %q: %w", topic, err)
	}

	return nil
}
func (p *Producer) Close() {
	p.client.Close()
}
