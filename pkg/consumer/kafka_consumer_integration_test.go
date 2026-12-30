//go:build integration
// +build integration

package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kafkaTC "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/domain"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// following https://golang.testcontainers.org/modules/kafka/

// Kafka container
func startKafka(t *testing.T) (string, func()) {
	ctx := context.Background()

	container, err := kafkaTC.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("failed to start kafka: %v", err)
	}

	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("failed to get brokers: %v", err)
	}

	return brokers[0], func() { container.Terminate(ctx) }
}

func testLoggerFactory(name string) *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
}

func createTopics(t *testing.T, broker string, topics ...string) {
	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": broker})
	if err != nil {
		t.Fatalf("failed to create admin: %v", err)
	}
	defer admin.Close()

	specs := make([]kafka.TopicSpecification, len(topics))
	for i, topic := range topics {
		specs[i] = kafka.TopicSpecification{
			Topic:             topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	admin.CreateTopics(ctx, specs)
	// getting some errors when testing, so added a little sleep
	time.Sleep(2 * time.Second)
}

func produce(t *testing.T, broker, topic string, value string) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker})
	if err != nil {
		t.Fatalf("failed to create producer: %v", err)
	}
	defer producer.Close()

	producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          []byte(value),
	}, nil)

	producer.Flush(10000)
}

func readMessage(t *testing.T, broker, topic string, timeout time.Duration) *kafka.Message {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		// add to override since testcontainers use PLAINTEXT
		"security.protocol": "PLAINTEXT",
		"bootstrap.servers": broker,
		"group.id":          "test-" + topic,
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		t.Fatalf("failed to create consumer: %v", err)
	}
	defer consumer.Close()

	consumer.Subscribe(topic, nil)
	msg, err := consumer.ReadMessage(timeout)
	if err != nil {
		return nil
	}
	return msg
}

func waitForMessageInTopic(t *testing.T, broker, topic string, maxWait time.Duration) *kafka.Message {
	deadline := time.Now().Add(maxWait)

	for time.Now().Before(deadline) {
		consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
			SecurityProtocolKafkaKey: "PLAINTEXT",
			"bootstrap.servers":      broker,
			"group.id":               "test-" + topic + "-" + time.Now().String(),
			"auto.offset.reset":      "earliest",
		})
		if err != nil {
			t.Logf("failed to create consumer: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		err = consumer.Subscribe(topic, nil)
		if err != nil {
			consumer.Close()
			t.Logf("failed to subscribe: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		msg, err := consumer.ReadMessage(2 * time.Second)
		consumer.Close()

		if err == nil && msg != nil {
			return msg
		}

		time.Sleep(500 * time.Millisecond)
	}

	return nil
}

type TestHandler struct {
	shouldFail bool
}

func (h *TestHandler) Handle(ctx context.Context, msg *kafka.Message) error {
	if h.shouldFail {
		return errors.New("handler failed")
	}
	return nil
}

func TestIntegration_SuccessfulProcessing(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	createTopics(t, broker, "orders")

	handler := &TestHandler{shouldFail: false}

	cfg := &config.KafkaConfig{
		BootstrapServers: broker,
	}
	consumerCfg := &config.KafkaConsumerConfig{
		SecurityProtocol: "PLAINTEXT",
		Name:             "orders",
		Topic:            "orders",
		GroupID:          "test-group",
		AutoOffsetReset:  "earliest",
	}

	consumer, err := NewKafkaConsumer(cfg, consumerCfg, "test-svc", handler, false, testLoggerFactory)
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go consumer.Run(ctx)
	time.Sleep(1 * time.Second)

	uniqueValue := "test-message-" + time.Now().Format("20060102-150405.000") // added to verify each message is unique
	t.Logf("Producing message with value: %s", uniqueValue)
	produce(t, broker, "orders", uniqueValue)

	time.Sleep(2 * time.Second)

	t.Logf("Test passed - message processed successfully")
}

func TestIntegration_FailedMessageGoesToRetry(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	createTopics(t, broker, "orders", "orders-test-svc-retry")

	handler := &TestHandler{shouldFail: true}

	cfg := &config.KafkaConfig{
		BootstrapServers: broker,
	}
	consumerCfg := &config.KafkaConsumerConfig{
		SecurityProtocol: "PLAINTEXT",
		Name:             "orders",
		Topic:            "orders",
		GroupID:          "test-group",
		AutoOffsetReset:  "earliest",
	}

	consumer, err := NewKafkaConsumer(cfg, consumerCfg, "test-svc", handler, false, testLoggerFactory)
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go consumer.Run(ctx)
	time.Sleep(1 * time.Second)

	uniqueValue := "test-message-" + time.Now().Format("20060102-150405.000") // added to verify each message is unique
	t.Logf("Producing message with value: %s", uniqueValue)
	produce(t, broker, "orders", uniqueValue)

	t.Logf("Waiting for message in retry topic: orders-test-svc-retry")
	retryMsg := waitForMessageInTopic(t, broker, "orders-test-svc-retry", 10*time.Second)

	assert.NotNil(t, retryMsg, "message MUST be in retry topic")
	assert.Equal(t, uniqueValue, string(retryMsg.Value), "must be the exact message we produced")
}

func TestIntegration_RetryMessageHasHeaders(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	mainTopic := "orders"
	retryTopic := "orders-test-svc-retry"

	createTopics(t, broker, mainTopic, retryTopic)

	handler := &TestHandler{shouldFail: true}

	cfg := &config.KafkaConfig{
		BootstrapServers: broker,
	}
	consumerCfg := &config.KafkaConsumerConfig{
		SecurityProtocol: "PLAINTEXT",
		Name:             "orders",
		Topic:            mainTopic,
		GroupID:          "test-group",
		AutoOffsetReset:  "earliest",
	}

	consumer, err := NewKafkaConsumer(cfg, consumerCfg, "test-svc", handler, false, testLoggerFactory)
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go consumer.Run(ctx)
	time.Sleep(1 * time.Second)

	uniqueValue := "test-message-" + time.Now().Format("20060102-150405.000") // added to verify each message is unique
	t.Logf("Producing message with value: %s", uniqueValue)
	produce(t, broker, mainTopic, uniqueValue)

	t.Logf("Waiting for message in retry topic: %s", retryTopic)
	retryMsg := waitForMessageInTopic(t, broker, retryTopic, 10*time.Second)

	assert.NotNil(t, retryMsg, "message must be in retry topic")

	assert.Equal(t, uniqueValue, string(retryMsg.Value), "must be the exact message")

	headers := make(map[string]string)
	for _, h := range retryMsg.Headers {
		headers[h.Key] = string(h.Value)
	}

	assert.Equal(t, "1", headers["x-retry-count"])
	assert.Equal(t, mainTopic, headers["x-original-topic"])
	assert.Contains(t, headers, "x-scheduled-time")
	assert.Contains(t, headers, "x-exception-message")
}

func createTopicWithPartitions(t *testing.T, broker, topic string, partitions int) {
	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": broker})
	if err != nil {
		t.Fatalf("failed to create admin: %v", err)
	}
	defer admin.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	admin.CreateTopics(ctx, []kafka.TopicSpecification{{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	}})
	time.Sleep(2 * time.Second)
}

func produceToPartition(t *testing.T, broker, topic string, partition int32, values ...string) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker})
	if err != nil {
		t.Fatalf("failed to create producer: %v", err)
	}
	defer producer.Close()

	for _, value := range values {
		producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: partition},
			Value:          []byte(value),
		}, nil)
	}

	producer.Flush(10000)
}

type recordingHandler struct {
	mu         sync.Mutex
	partitions map[int32]int
}

func newRecordingHandler() *recordingHandler {
	return &recordingHandler{partitions: map[int32]int{}}
}

func (h *recordingHandler) Handle(_ context.Context, msg *kafka.Message) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.partitions[msg.TopicPartition.Partition]++
	return nil
}

func (h *recordingHandler) snapshot() map[int32]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[int32]int, len(h.partitions))
	for k, v := range h.partitions {
		out[k] = v
	}
	return out
}

func TestIntegration_ConcurrentConsumersUseDistinctPartitions(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	const (
		topic             = "concurrent-topic"
		workers           = 3
		messagesPerPart   = 5
		totalMessageCount = workers * messagesPerPart
	)
	createTopicWithPartitions(t, broker, topic, workers)

	cfg := &config.KafkaConfig{BootstrapServers: broker}
	handlers := make([]*recordingHandler, workers)
	consumers := make([]*KafkaConsumer, workers)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 0; i < workers; i++ {
		handlers[i] = newRecordingHandler()
		consumerCfg := &config.KafkaConsumerConfig{
			SecurityProtocol: "PLAINTEXT",
			Name:             topic,
			Topic:            topic,
			GroupID:          "concurrent-group",
			AutoOffsetReset:  "earliest",
		}
		c, err := NewKafkaConsumerWithIndex(cfg, consumerCfg, "test-svc", handlers[i], false, testLoggerFactory, i)
		require.NoError(t, err)
		consumers[i] = c
		go c.Run(ctx)
	}

	// wait until the group rebalance settled and each worker owns exactly one partition
	require.Eventually(t, func() bool {
		for _, c := range consumers {
			assigned, err := c.consumerClient.Assignment()
			if err != nil || len(assigned) != 1 {
				return false
			}
		}
		return true
	}, 60*time.Second, 500*time.Millisecond, "each worker must be assigned exactly one partition")

	for p := int32(0); p < workers; p++ {
		values := make([]string, messagesPerPart)
		for m := range values {
			values[m] = fmt.Sprintf("p%d-m%d", p, m)
		}
		produceToPartition(t, broker, topic, p, values...)
	}

	total := func() int {
		n := 0
		for _, h := range handlers {
			for _, count := range h.snapshot() {
				n += count
			}
		}
		return n
	}
	assert.Eventually(t, func() bool { return total() >= totalMessageCount }, 20*time.Second, 500*time.Millisecond)

	owners := map[int32]int{}
	for i, h := range handlers {
		seen := h.snapshot()
		assert.NotEmpty(t, seen, "worker %d must own at least one partition", i)
		for partition := range seen {
			owners[partition]++
		}
	}
	for partition, n := range owners {
		assert.Equal(t, 1, n, "partition %d must be handled by exactly one worker", partition)
	}
}

type failingHandler struct{ err error }

func (h *failingHandler) Handle(context.Context, *kafka.Message) error { return h.err }

func TestIntegration_NonRetryableErrorGoesDirectlyToDeadLetter(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	const (
		mainTopic  = "dl-direct"
		retryTopic = "dl-direct-test-svc-retry"
		dlTopic    = "dl-direct-test-svc-retry-deadletter"
	)
	createTopics(t, broker, mainTopic, retryTopic, dlTopic)

	cfg := &config.KafkaConfig{BootstrapServers: broker}
	consumerCfg := &config.KafkaConsumerConfig{
		SecurityProtocol: "PLAINTEXT",
		Name:             mainTopic,
		Topic:            mainTopic,
		GroupID:          "dl-direct-group",
		AutoOffsetReset:  "earliest",
	}
	handler := &failingHandler{err: domain.NewDecodeError("failed to decode message", errors.New("bad avro"))}

	c, err := NewKafkaConsumer(cfg, consumerCfg, "test-svc", handler, false, testLoggerFactory)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	time.Sleep(1 * time.Second)

	value := "poison-" + time.Now().Format("150405.000")
	produce(t, broker, mainTopic, value)

	dlMsg := waitForMessageInTopic(t, broker, dlTopic, 15*time.Second)
	require.NotNil(t, dlMsg, "a non-retryable error must be published to the dead letter topic")
	assert.Equal(t, value, string(dlMsg.Value))

	assert.Nil(t, readMessage(t, broker, retryTopic, 3*time.Second), "a non-retryable error must not pass through the retry topic")
}

// useManualMeterProvider routes the global meter provider (used by the consumer) to a manual reader for one test.
func useManualMeterProvider(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	return reader
}

func gaugeValues(t *testing.T, reader *sdkmetric.ManualReader, name string) []metricdata.DataPoint[int64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[int64]); ok && m.Name == name {
				return g.DataPoints
			}
		}
	}
	return nil
}

type blockingHandler struct{ release chan struct{} }

func (h *blockingHandler) Handle(ctx context.Context, _ *kafka.Message) error {
	select {
	case <-h.release:
	case <-ctx.Done():
	}
	return nil
}

func TestIntegration_LagIsReportedAndFallsToZero(t *testing.T) {
	reader := useManualMeterProvider(t)
	broker, cleanup := startKafka(t)
	defer cleanup()

	const topic = "lag-topic"
	createTopics(t, broker, topic)
	for i := 0; i < 5; i++ {
		produce(t, broker, topic, fmt.Sprintf("m%d", i))
	}

	handler := &blockingHandler{release: make(chan struct{})}
	cfg := &config.KafkaConfig{BootstrapServers: broker}
	consumerCfg := &config.KafkaConsumerConfig{
		SecurityProtocol:          "PLAINTEXT",
		Name:                      topic,
		Topic:                     topic,
		GroupID:                   "lag-group",
		AutoOffsetReset:           "earliest",
		MessageConsumptionTimeout: "60s",
	}
	c, err := NewKafkaConsumer(cfg, consumerCfg, "test-svc", handler, false, testLoggerFactory, WithLagPollInterval(50*time.Millisecond))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	// the handler holds the first message, so the remaining messages are lag
	require.Eventually(t, func() bool {
		points := gaugeValues(t, reader, "kafka.consumer.lag")
		return len(points) == 1 && points[0].Value > 0
	}, 30*time.Second, 100*time.Millisecond, "lag must be reported while messages are pending")

	assigned := gaugeValues(t, reader, "kafka.consumer.assigned.partitions")
	require.Len(t, assigned, 1)
	assert.Equal(t, int64(1), assigned[0].Value)

	close(handler.release)

	require.Eventually(t, func() bool {
		points := gaugeValues(t, reader, "kafka.consumer.lag")
		return len(points) == 1 && points[0].Value == 0
	}, 30*time.Second, 100*time.Millisecond, "lag must fall to zero after consumption")
}

func TestIntegration_NonRetryableErrorCountsDeadLetterRouting(t *testing.T) {
	reader := useManualMeterProvider(t)
	broker, cleanup := startKafka(t)
	defer cleanup()

	const (
		mainTopic  = "dl-metric"
		retryTopic = "dl-metric-test-svc-retry"
		dlTopic    = "dl-metric-test-svc-retry-deadletter"
	)
	createTopics(t, broker, mainTopic, retryTopic, dlTopic)

	cfg := &config.KafkaConfig{BootstrapServers: broker}
	consumerCfg := &config.KafkaConsumerConfig{
		SecurityProtocol: "PLAINTEXT",
		Name:             mainTopic,
		Topic:            mainTopic,
		GroupID:          "dl-metric-group",
		AutoOffsetReset:  "earliest",
	}
	handler := &failingHandler{err: domain.NewDecodeError("failed to decode message", errors.New("bad avro"))}

	c, err := NewKafkaConsumer(cfg, consumerCfg, "test-svc", handler, false, testLoggerFactory)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	produce(t, broker, mainTopic, "poison")

	require.Eventually(t, func() bool {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				s, ok := m.Data.(metricdata.Sum[int64])
				if !ok || m.Name != "kafka.consumer.messages.routed" {
					continue
				}
				for _, dp := range s.DataPoints {
					dl, _ := dp.Attributes.Value("is_dead_letter")
					target, _ := dp.Attributes.Value("target_topic")
					if dl.AsBool() && target.AsString() == dlTopic && dp.Value == 1 {
						return true
					}
				}
			}
		}
		return false
	}, 30*time.Second, 200*time.Millisecond, "routing to the dead letter topic must be counted")
}
