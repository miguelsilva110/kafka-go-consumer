package manager

import (
	"context"
	"log/slog"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/consumer"
)

type MockMessageHandler struct {
	mock.Mock
}

func (m *MockMessageHandler) Handle(ctx context.Context, msg *kafka.Message) error {
	args := m.Called(ctx, msg)
	return args.Error(0)
}

func newTestLoggerFactory() func(string) *slog.Logger {
	return func(_ string) *slog.Logger {
		return slog.New(slog.NewTextHandler(os.Stdout, nil))
	}
}

func TestNewKafkaConsumerManager_Success(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{
				Name:    "test-consumer",
				Topic:   "test-topic",
				GroupID: "test-group",
			},
		},
	}

	handler := new(MockMessageHandler)
	registry := map[string]consumer.MessageHandler{
		"test-consumer": handler,
	}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.NotNil(t, manager)
	assert.Len(t, manager.mainConsumers, 1)
	assert.Len(t, manager.retryConsumers, 1)
}

func TestNewKafkaConsumerManager_MissingHandler(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{
				Name:  "test-consumer",
				Topic: "test-topic",
			},
		},
	}

	registry := map[string]consumer.MessageHandler{}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.Error(t, err)
	assert.Nil(t, manager)
	assert.Contains(t, err.Error(), "no handler registered for key: test-consumer")
}

func TestNewKafkaConsumerManager_MultipleConsumers(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{
				Name:    "consumer-1",
				Topic:   "topic-1",
				GroupID: "group-1",
			},
			{
				Name:    "consumer-2",
				Topic:   "topic-2",
				GroupID: "group-2",
			},
		},
	}

	handler1 := new(MockMessageHandler)
	handler2 := new(MockMessageHandler)
	registry := map[string]consumer.MessageHandler{
		"consumer-1": handler1,
		"consumer-2": handler2,
	}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.Len(t, manager.mainConsumers, 2)
	assert.Len(t, manager.retryConsumers, 2)
}

func TestNewKafkaConsumerManager_RetryTopicNaming(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{
				Name:    "test-consumer",
				Topic:   "orders",
				GroupID: "test-group",
			},
		},
	}

	handler := new(MockMessageHandler)
	registry := map[string]consumer.MessageHandler{
		"test-consumer": handler,
	}

	manager, err := NewKafkaConsumerManager("order-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.Equal(t, "orders", manager.mainConsumers[0].TopicName)
	assert.Equal(t, "orders-order-service-retry", manager.retryConsumers[0].TopicName)
}

func TestNewKafkaConsumerManager_EmptyConsumerList(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer:         &[]config.KafkaConsumerConfig{},
	}

	registry := map[string]consumer.MessageHandler{}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.NotNil(t, manager)
	assert.Len(t, manager.mainConsumers, 0)
	assert.Len(t, manager.retryConsumers, 0)
}

func TestNewKafkaConsumerManager_DLTopicNaming(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{
				Name:    "test-consumer",
				Topic:   "orders",
				GroupID: "test-group",
			},
		},
	}

	handler := new(MockMessageHandler)
	registry := map[string]consumer.MessageHandler{
		"test-consumer": handler,
	}

	manager, err := NewKafkaConsumerManager("order-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.Equal(t, "orders-order-service-retry-deadletter", manager.retryConsumers[0].OnErrorTopicName)
}

func TestNewKafkaConsumerManager_Concurrency(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{Name: "test-consumer", Topic: "test-topic", GroupID: "test-group", Concurrency: 3},
		},
	}
	registry := map[string]consumer.MessageHandler{"test-consumer": new(MockMessageHandler)}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.Len(t, manager.mainConsumers, 3)
	assert.Len(t, manager.retryConsumers, 1)
	for _, c := range manager.mainConsumers {
		assert.Equal(t, "test-topic", c.TopicName)
	}
}

func TestNewKafkaConsumerManager_ConcurrencyDefault(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{Name: "test-consumer", Topic: "test-topic", GroupID: "test-group"},
		},
	}
	registry := map[string]consumer.MessageHandler{"test-consumer": new(MockMessageHandler)}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.Len(t, manager.mainConsumers, 1)
	assert.Len(t, manager.retryConsumers, 1)
}

func TestNewKafkaConsumerManager_ConcurrencyNegative(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{Name: "test-consumer", Topic: "test-topic", GroupID: "test-group", Concurrency: -1},
		},
	}
	registry := map[string]consumer.MessageHandler{"test-consumer": new(MockMessageHandler)}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.Error(t, err)
	assert.Nil(t, manager)
	assert.Contains(t, err.Error(), "test-consumer")
	assert.Contains(t, err.Error(), "concurrency must be >= 0")
}

func TestNewKafkaConsumerManager_ConcurrencyMultipleTopics(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{Name: "consumer-1", Topic: "topic-1", GroupID: "group-1", Concurrency: 2},
			{Name: "consumer-2", Topic: "topic-2", GroupID: "group-2", Concurrency: 3},
		},
	}
	registry := map[string]consumer.MessageHandler{
		"consumer-1": new(MockMessageHandler),
		"consumer-2": new(MockMessageHandler),
	}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, newTestLoggerFactory())

	assert.NoError(t, err)
	assert.Len(t, manager.mainConsumers, 5)
	assert.Len(t, manager.retryConsumers, 2)
}

func TestNewKafkaConsumerManager_InvalidConfigBuildsNoConsumers(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{Name: "consumer-1", Topic: "topic-1", GroupID: "group-1", Concurrency: 3},
			{Name: "consumer-2", Topic: "topic-2", GroupID: "group-2", Concurrency: -1},
		},
	}
	registry := map[string]consumer.MessageHandler{
		"consumer-1": new(MockMessageHandler),
		"consumer-2": new(MockMessageHandler),
	}

	loggerCalls := 0
	countingLoggerFactory := func(name string) *slog.Logger {
		loggerCalls++
		return newTestLoggerFactory()(name)
	}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, countingLoggerFactory)

	assert.Error(t, err)
	assert.Nil(t, manager)
	// only the manager's own logger: no consumer (each creates one) was built before validation failed
	assert.Equal(t, 1, loggerCalls)
}

func TestNewKafkaConsumerManager_MissingHandlerBuildsNoConsumers(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			{Name: "consumer-1", Topic: "topic-1", GroupID: "group-1", Concurrency: 2},
			{Name: "consumer-2", Topic: "topic-2", GroupID: "group-2"},
		},
	}
	registry := map[string]consumer.MessageHandler{"consumer-1": new(MockMessageHandler)}

	loggerCalls := 0
	countingLoggerFactory := func(name string) *slog.Logger {
		loggerCalls++
		return newTestLoggerFactory()(name)
	}

	manager, err := NewKafkaConsumerManager("test-service", cfg, registry, countingLoggerFactory)

	assert.Error(t, err)
	assert.Nil(t, manager)
	assert.Contains(t, err.Error(), "no handler registered for key: consumer-2")
	assert.Equal(t, 1, loggerCalls)
}

func newTestConsumerConfig(name, securityProtocol string, concurrency int) config.KafkaConsumerConfig {
	return config.KafkaConsumerConfig{
		Name:             name,
		Topic:            name + "-topic",
		GroupID:          name + "-group",
		SecurityProtocol: securityProtocol,
		Concurrency:      concurrency,
	}
}

func registryFor(names ...string) map[string]consumer.MessageHandler {
	registry := map[string]consumer.MessageHandler{}
	for _, name := range names {
		registry[name] = new(MockMessageHandler)
	}
	return registry
}

func TestNewKafkaConsumerManager_SharesOneProducerPerSecurityProtocol(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer: &[]config.KafkaConsumerConfig{
			newTestConsumerConfig("a", "PLAINTEXT", 3),
			newTestConsumerConfig("b", "PLAINTEXT", 2),
			newTestConsumerConfig("c", "SSL", 1),
		},
	}

	m, err := NewKafkaConsumerManager("svc", cfg, registryFor("a", "b", "c"), newTestLoggerFactory())
	assert.NoError(t, err)

	// 3 + 2 + 1 main workers and 3 retry consumers used to open 9 producers
	assert.Len(t, m.mainConsumers, 6)
	assert.Len(t, m.retryConsumers, 3)
	assert.Len(t, m.producers, 2)
	t.Cleanup(m.closeProducers)
}

func TestStartConsumers_ClosesSharedProducersWhenStopped(t *testing.T) {
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer:         &[]config.KafkaConsumerConfig{newTestConsumerConfig("a", "PLAINTEXT", 3)},
	}
	m, err := NewKafkaConsumerManager("svc", cfg, registryFor("a"), newTestLoggerFactory())
	assert.NoError(t, err)
	assert.Len(t, m.producers, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.NoError(t, m.StartConsumers(ctx))

	for protocol, producer := range m.producers {
		assert.True(t, producer.IsClosed(), "producer for %s must be closed once all consumers stopped", protocol)
	}
}

// The second consumer fails to build (bad poll interval). Nothing created for the first one may stay open.
func TestNewKafkaConsumerManager_ClosesProducersWhenBuildFails(t *testing.T) {
	bad := newTestConsumerConfig("b", "PLAINTEXT", 1)
	bad.PollInterval = "not-a-duration"
	cfg := &config.KafkaConfig{
		BootstrapServers: "localhost:9092",
		Consumer:         &[]config.KafkaConsumerConfig{newTestConsumerConfig("a", "PLAINTEXT", 2), bad},
	}

	before := runtime.NumGoroutine()
	_, err := NewKafkaConsumerManager("svc", cfg, registryFor("a", "b"), newTestLoggerFactory())
	assert.Error(t, err)

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	assert.LessOrEqual(t, runtime.NumGoroutine(), before, "producers created before the failure were not closed")
}
