package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/domain"
	"go.opentelemetry.io/otel"
)

// A delivery report that arrives after sendToErrorTopic returned early (context cancelled or 3s timeout)
// must not crash the process. The client's poller goroutine writes it to the delivery channel.
func TestSendToErrorTopic_LateDeliveryReportDoesNotPanic(t *testing.T) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  "127.0.0.1:1", // nothing listens here, so the delivery fails by timeout
		"message.timeout.ms": 500,
	})
	require.NoError(t, err)
	defer producer.Close()

	c := &KafkaConsumer{
		onErrorProducerClient: producer,
		kafkaTracer:           otel.Tracer("test"),
		logger:                slog.New(slog.NewTextHandler(io.Discard, nil)),
		TopicName:             "orders",
	}

	topic := "orders"
	msg := &kafka.Message{TopicPartition: kafka.TopicPartition{Topic: &topic}, Value: []byte("v")}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = c.sendToErrorTopic(ctx, msg, "orders-svc-retry", 1, errors.New("boom"))
	require.ErrorIs(t, err, context.Canceled)

	// The failed delivery report is written to the delivery channel after message.timeout.ms (500ms) plus the
	// client's 1s timeout scan. With the old deferred close this panicked inside the client's poller goroutine.
	time.Sleep(3 * time.Second)
}

func TestErrorTopicFor(t *testing.T) {
	const (
		retryTopic = "orders-svc-retry"
		dlTopic    = "orders-svc-retry-deadletter"
	)
	mainConsumer := &KafkaConsumer{
		TopicName:           "orders",
		OnErrorTopicName:    retryTopic,
		DeadLetterTopicName: dlTopic,
		maxRetries:          5,
	}
	retryConsumer := &KafkaConsumer{
		TopicName:           retryTopic,
		OnErrorTopicName:    dlTopic,
		DeadLetterTopicName: dlTopic,
		isRetryConsumer:     true,
		maxRetries:          5,
	}

	retryable := errors.New("db down")
	nonRetryable := domain.NewDecodeError("bad payload", errors.New("eof"))

	tests := []struct {
		name       string
		consumer   *KafkaConsumer
		err        error
		retryCount int
		want       string
	}{
		{"main, retryable error goes to retry topic", mainConsumer, retryable, 0, retryTopic},
		{"main, non-retryable error goes directly to dead letter", mainConsumer, nonRetryable, 0, dlTopic},
		{"retry, retryable error below the limit goes back to retry topic", retryConsumer, retryable, 2, retryTopic},
		{"retry, retryable error at the limit goes to dead letter", retryConsumer, retryable, 5, dlTopic},
		{"retry, non-retryable error goes to dead letter", retryConsumer, nonRetryable, 1, dlTopic},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := tt.consumer.errorTopicFor(tt.err, tt.retryCount)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGetDeadLetterTopicName(t *testing.T) {
	consumerCfg := &config.KafkaConsumerConfig{Topic: "orders"}

	assert.Equal(t, "orders-svc-retry-deadletter", GetDeadLetterTopicName(consumerCfg, "svc"))

	_, fromRetryConsumer := GetTopicNameAndErrorTopicName(consumerCfg, "svc", true)
	assert.Equal(t, fromRetryConsumer, GetDeadLetterTopicName(consumerCfg, "svc"))
}

// A config error found after the Kafka clients were created used to leave them open. The constructor now resolves the
// whole config before creating any client. Goroutines only reveal leaked producers: an idle consumer client starts none.
func TestNewKafkaConsumer_InvalidConfigDoesNotLeakClients(t *testing.T) {
	cfg := &config.KafkaConfig{BootstrapServers: "127.0.0.1:1"}
	consumerCfg := &config.KafkaConsumerConfig{
		Name:                      "orders",
		Topic:                     "orders",
		GroupID:                   "g",
		SecurityProtocol:          "PLAINTEXT",
		MessageConsumptionTimeout: "not-a-duration",
	}

	before := runtime.NumGoroutine()

	_, err := NewKafkaConsumer(cfg, consumerCfg, "svc", &noopHandler{}, false, discardLoggerFactory)
	require.Error(t, err)

	// Polled by hand: assert.Eventually runs its condition in a goroutine of its own, which would skew the count.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	assert.LessOrEqual(t, runtime.NumGoroutine(), before, "kafka clients created before the config error were not closed")
}

type noopHandler struct{}

func (noopHandler) Handle(context.Context, *kafka.Message) error { return nil }

func discardLoggerFactory(string) *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
