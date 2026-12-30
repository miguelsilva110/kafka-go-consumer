package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	DefaultLagPollInterval = 15 * time.Second
	watermarkQueryTimeout  = 1000 // ms
)

// offsetQuerier is the subset of *kafka.Consumer the lag observer needs.
type offsetQuerier interface {
	Assignment() ([]kafka.TopicPartition, error)
	QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (low, high int64, err error)
	Position(partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error)
}

// lagObserver polls the broker for consumer lag in the background and serves the last snapshot to the metric callback.
// Watermarks are queried from the broker rather than read from the client cache, because the cache goes stale
// as soon as the consumer stops fetching, which is exactly when lag matters.
type lagObserver struct {
	client          offsetQuerier
	groupID         string
	topicName       string
	isRetryConsumer bool
	consumerIndex   int
	interval        time.Duration
	logger          *slog.Logger

	lagGauge      metric.Int64ObservableGauge
	assignedGauge metric.Int64ObservableGauge
	registration  metric.Registration

	mu        sync.RWMutex
	partition map[int32]int64 // partition -> lag
	assigned  int
}

func newLagObserver(
	client offsetQuerier,
	groupID, topicName string,
	isRetryConsumer bool,
	consumerIndex int,
	interval time.Duration,
	logger *slog.Logger,
) *lagObserver {
	return &lagObserver{
		client:          client,
		groupID:         groupID,
		topicName:       topicName,
		isRetryConsumer: isRetryConsumer,
		consumerIndex:   consumerIndex,
		interval:        interval,
		logger:          logger,
		partition:       map[int32]int64{},
	}
}

func (o *lagObserver) register(meter metric.Meter) error {
	lagGauge, err := meter.Int64ObservableGauge(
		"kafka.consumer.lag",
		metric.WithDescription("Consumer lag in messages for assigned partitions"),
		metric.WithUnit("{message}"),
	)
	if err != nil {
		return fmt.Errorf("failed to create consumer lag metric: %w", err)
	}

	assignedGauge, err := meter.Int64ObservableGauge(
		"kafka.consumer.assigned.partitions",
		metric.WithDescription("Number of partitions currently assigned to the consumer"),
		metric.WithUnit("{partition}"),
	)
	if err != nil {
		return fmt.Errorf("failed to create assigned partitions metric: %w", err)
	}

	o.lagGauge, o.assignedGauge = lagGauge, assignedGauge
	registration, err := meter.RegisterCallback(o.observe, lagGauge, assignedGauge)
	if err != nil {
		return fmt.Errorf("failed to register lag callback: %w", err)
	}
	o.registration = registration
	return nil
}

func (o *lagObserver) unregister() {
	if o.registration == nil {
		return
	}
	if err := o.registration.Unregister(); err != nil {
		o.logger.Debug("failed to unregister lag callback", slog.Any("error", err))
	}
	o.registration = nil
}

func (o *lagObserver) run(ctx context.Context) {
	ticker := time.NewTicker(o.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.refresh()
		}
	}
}

// refresh queries the broker and replaces the snapshot. On any error the previous snapshot is kept:
// reporting zero would make a broken consumer look healthy.
func (o *lagObserver) refresh() {
	assignment, err := o.client.Assignment()
	if err != nil {
		o.logger.Debug("lag: failed to get assignment", slog.Any("error", err))
		return
	}

	lag := make(map[int32]int64, len(assignment))
	for _, tp := range assignment {
		_, high, err := o.client.QueryWatermarkOffsets(o.topicName, tp.Partition, watermarkQueryTimeout)
		if err != nil {
			o.logger.Debug("lag: failed to query watermarks", slog.Int("partition", int(tp.Partition)), slog.Any("error", err))
			return
		}

		positions, err := o.client.Position([]kafka.TopicPartition{tp})
		if err != nil || len(positions) != 1 {
			o.logger.Debug("lag: failed to get position", slog.Int("partition", int(tp.Partition)), slog.Any("error", err))
			return
		}

		// before the first fetch the position is a logical offset (negative); skip until it is known
		position := int64(positions[0].Offset)
		if position < 0 {
			continue
		}

		lag[tp.Partition] = max(high-position, 0)
	}

	o.mu.Lock()
	o.partition = lag
	o.assigned = len(assignment)
	o.mu.Unlock()
}

func (o *lagObserver) snapshot() (map[int32]int64, int) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make(map[int32]int64, len(o.partition))
	for p, l := range o.partition {
		out[p] = l
	}
	return out, o.assigned
}

func (o *lagObserver) observe(_ context.Context, obs metric.Observer) error {
	lag, assigned := o.snapshot()

	common := []attribute.KeyValue{
		attribute.String("topic", o.topicName),
		attribute.String("group_id", o.groupID),
		attribute.Int("consumer_index", o.consumerIndex),
		attribute.Bool("is_retry", o.isRetryConsumer),
	}

	for partition, l := range lag {
		attrs := append(append([]attribute.KeyValue{}, common...), attribute.Int("partition", int(partition)))
		obs.ObserveInt64(o.lagGauge, l, metric.WithAttributes(attrs...))
	}
	obs.ObserveInt64(o.assignedGauge, int64(assigned), metric.WithAttributes(common...))
	return nil
}
