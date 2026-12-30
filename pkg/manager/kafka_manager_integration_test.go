//go:build integration
// +build integration

package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kafkaTC "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/consumer"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/domain"
)

const (
	integrationService = "test-svc"
	integrationWorkers = 3
)

func startKafka(t *testing.T) (string, func()) {
	ctx := context.Background()

	container, err := kafkaTC.Run(ctx, "confluentinc/confluent-local:7.5.0")
	require.NoError(t, err, "failed to start kafka")

	brokers, err := container.Brokers(ctx)
	require.NoError(t, err, "failed to get brokers")

	return brokers[0], func() { _ = container.Terminate(ctx) }
}

func integrationLoggerFactory(_ string) *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
}

func createTopic(t *testing.T, broker, topic string, partitions int) {
	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": broker, "broker.address.family": "v4"})
	require.NoError(t, err)
	defer admin.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err = admin.CreateTopics(ctx, []kafka.TopicSpecification{{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	}})
	require.NoError(t, err)
	time.Sleep(2 * time.Second)
}

func produceToPartition(t *testing.T, broker, topic string, partition int32, values ...string) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker, "broker.address.family": "v4"})
	require.NoError(t, err)
	defer producer.Close()

	// delivery reports must be read from a channel, otherwise Flush waits for them until it times out
	deliveries := make(chan kafka.Event, len(values))
	for _, value := range values {
		require.NoError(t, producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: partition},
			Value:          []byte(value),
		}, deliveries))
	}
	for range values {
		select {
		case ev := <-deliveries:
			require.NoError(t, ev.(*kafka.Message).TopicPartition.Error)
		case <-time.After(30 * time.Second):
			t.Fatal("timed out waiting for delivery report")
		}
	}
}

// waitForSettledGroup waits until the group is stable and every partition of the topic
// belongs to a different member, with exactly `workers` members holding partitions.
func waitForSettledGroup(t *testing.T, broker, group, topic string, workers int) {
	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": broker, "broker.address.family": "v4"})
	require.NoError(t, err)
	defer admin.Close()

	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		res, err := admin.DescribeConsumerGroups(ctx, []string{group})
		if err != nil || len(res.ConsumerGroupDescriptions) != 1 {
			return false
		}
		desc := res.ConsumerGroupDescriptions[0]
		if desc.Error.Code() != kafka.ErrNoError || desc.State != kafka.ConsumerGroupStateStable {
			return false
		}

		holders := 0
		for _, member := range desc.Members {
			onTopic := 0
			for _, tp := range member.Assignment.TopicPartitions {
				if tp.Topic != nil && *tp.Topic == topic {
					onTopic++
				}
			}
			if onTopic > 0 {
				if onTopic != 1 {
					return false
				}
				holders++
			}
		}
		return holders == workers
	}, 90*time.Second, time.Second, "group must settle with one partition per worker")
}

// startManager builds a manager with the given concurrency and runs it until the test ends.
func startManager(t *testing.T, broker, topic, group string, concurrency int, handler consumer.MessageHandler) {
	cfg := &config.KafkaConfig{
		BootstrapServers: broker,
		Consumer: &[]config.KafkaConsumerConfig{{
			Name:             topic,
			Topic:            topic,
			GroupID:          group,
			AutoOffsetReset:  "earliest",
			SecurityProtocol: "PLAINTEXT",
			Concurrency:      concurrency,
		}},
	}

	m, err := NewKafkaConsumerManager(integrationService, cfg, map[string]consumer.MessageHandler{topic: handler}, integrationLoggerFactory)
	require.NoError(t, err)
	require.Len(t, m.mainConsumers, concurrency)
	require.Len(t, m.retryConsumers, 1)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = m.StartConsumers(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Log("manager did not stop within 30s")
		}
	})
}

// barrierHandler blocks every message until messages from `want` distinct partitions are
// being handled at the same time. A single worker can never satisfy it.
type barrierHandler struct {
	want int

	mu       sync.Mutex
	arrived  map[int32]bool
	released chan struct{}
	inFlight map[int32]int
	maxByPar map[int32]int
	handled  map[int32]int
}

func newBarrierHandler(want int) *barrierHandler {
	return &barrierHandler{
		want:     want,
		arrived:  map[int32]bool{},
		released: make(chan struct{}),
		inFlight: map[int32]int{},
		maxByPar: map[int32]int{},
		handled:  map[int32]int{},
	}
}

func (h *barrierHandler) Handle(_ context.Context, msg *kafka.Message) error {
	p := msg.TopicPartition.Partition

	h.mu.Lock()
	h.arrived[p] = true
	h.inFlight[p]++
	if h.inFlight[p] > h.maxByPar[p] {
		h.maxByPar[p] = h.inFlight[p]
	}
	if len(h.arrived) == h.want {
		select {
		case <-h.released:
		default:
			close(h.released)
		}
	}
	h.mu.Unlock()

	var err error
	select {
	case <-h.released:
	case <-time.After(30 * time.Second):
		err = fmt.Errorf("barrier timeout: not enough partitions handled concurrently")
	}

	h.mu.Lock()
	h.inFlight[p]--
	h.handled[p]++
	h.mu.Unlock()
	return err
}

// orderHandler records the sequence of values seen per partition.
type orderHandler struct {
	mu  sync.Mutex
	seq map[int32][]string
}

func (h *orderHandler) Handle(_ context.Context, msg *kafka.Message) error {
	// small delay so workers overlap in time and any ordering bug would show
	time.Sleep(20 * time.Millisecond)

	h.mu.Lock()
	defer h.mu.Unlock()
	h.seq[msg.TopicPartition.Partition] = append(h.seq[msg.TopicPartition.Partition], string(msg.Value))
	return nil
}

func (h *orderHandler) total() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, s := range h.seq {
		n += len(s)
	}
	return n
}

func TestIntegration_ManagerConcurrency(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	t.Run("workers process different partitions at the same time", func(t *testing.T) {
		topic, group := "barrier-topic", "barrier-group"
		createTopic(t, broker, topic, integrationWorkers)
		createTopic(t, broker, topic+"-"+integrationService+"-retry", 1)

		handler := newBarrierHandler(integrationWorkers)
		startManager(t, broker, topic, group, integrationWorkers, handler)
		waitForSettledGroup(t, broker, group, topic, integrationWorkers)

		for p := int32(0); p < integrationWorkers; p++ {
			produceToPartition(t, broker, topic, p, fmt.Sprintf("p%d-m0", p), fmt.Sprintf("p%d-m1", p))
		}

		assert.Eventually(t, func() bool {
			handler.mu.Lock()
			defer handler.mu.Unlock()
			n := 0
			for _, c := range handler.handled {
				n += c
			}
			return n >= integrationWorkers*2
		}, 40*time.Second, 500*time.Millisecond, "all messages must be handled")

		select {
		case <-handler.released:
		default:
			t.Fatal("messages from different partitions were never in flight together")
		}

		handler.mu.Lock()
		defer handler.mu.Unlock()
		assert.Len(t, handler.arrived, integrationWorkers)
		for p, max := range handler.maxByPar {
			assert.Equal(t, 1, max, "partition %d was handled by more than one worker at once", p)
		}
	})

	t.Run("order is kept inside each partition", func(t *testing.T) {
		const perPartition = 20
		topic, group := "order-topic", "order-group"
		createTopic(t, broker, topic, integrationWorkers)
		createTopic(t, broker, topic+"-"+integrationService+"-retry", 1)

		handler := &orderHandler{seq: map[int32][]string{}}
		startManager(t, broker, topic, group, integrationWorkers, handler)
		waitForSettledGroup(t, broker, group, topic, integrationWorkers)

		expected := map[int32][]string{}
		for p := int32(0); p < integrationWorkers; p++ {
			values := make([]string, perPartition)
			for i := range values {
				values[i] = fmt.Sprintf("p%d-m%02d", p, i)
			}
			expected[p] = values
			produceToPartition(t, broker, topic, p, values...)
		}

		require.Eventually(t, func() bool {
			return handler.total() >= integrationWorkers*perPartition
		}, 60*time.Second, 500*time.Millisecond, "all messages must be handled")

		handler.mu.Lock()
		defer handler.mu.Unlock()
		for p, want := range expected {
			assert.Equal(t, want, handler.seq[p], "partition %d must be handled in order, exactly once", p)
		}
	})
}

// routingHandler fails every message from the main topic. Values starting with "bad" fail with a non-retryable error.
// Messages that come back through the retry topic succeed and are recorded.
type routingHandler struct {
	mainTopic string

	mu        sync.Mutex
	succeeded map[string]int
}

func (h *routingHandler) Handle(_ context.Context, msg *kafka.Message) error {
	value := string(msg.Value)
	if *msg.TopicPartition.Topic == h.mainTopic {
		if strings.HasPrefix(value, "bad") {
			return domain.NewDecodeError("bad payload", errors.New("eof"))
		}
		return errors.New("temporary failure")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.succeeded[value]++
	return nil
}

func (h *routingHandler) snapshot() map[string]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]int, len(h.succeeded))
	for k, v := range h.succeeded {
		out[k] = v
	}
	return out
}

func collectValues(t *testing.T, broker, topic string, want int, wait time.Duration) []string {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":     broker,
		"broker.address.family": "v4",
		"security.protocol":     "PLAINTEXT",
		"group.id":              "collect-" + topic,
		"auto.offset.reset":     "earliest",
	})
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Subscribe(topic, nil))

	var values []string
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		msg, err := c.ReadMessage(500 * time.Millisecond)
		if err != nil {
			continue
		}
		values = append(values, string(msg.Value))
		if len(values) >= want {
			// keep reading briefly to catch unexpected extra messages
			deadline = time.Now().Add(2 * time.Second)
			want = int(^uint(0) >> 1)
		}
	}
	return values
}

func TestIntegration_ManagerSharedProducerUnderConcurrentFailures(t *testing.T) {
	broker, cleanup := startKafka(t)
	defer cleanup()

	const (
		topic        = "shared-producer-topic"
		group        = "shared-producer-group"
		perPartition = 6
	)
	retryTopic := topic + "-" + integrationService + "-retry"
	dlTopic := retryTopic + "-deadletter"

	createTopic(t, broker, topic, integrationWorkers)
	createTopic(t, broker, retryTopic, 1)
	createTopic(t, broker, dlTopic, 1)

	handler := &routingHandler{mainTopic: topic, succeeded: map[string]int{}}
	startManager(t, broker, topic, group, integrationWorkers, handler)
	waitForSettledGroup(t, broker, group, topic, integrationWorkers)

	// per partition: 1 poison message (m0) and the rest fail once with a retryable error
	wantRetried := map[string]bool{}
	wantDeadLetter := map[string]bool{}
	for p := int32(0); p < integrationWorkers; p++ {
		values := make([]string, perPartition)
		for i := range values {
			prefix := "ok"
			if i == 0 {
				prefix = "bad"
				wantDeadLetter[fmt.Sprintf("%s-p%d-m%d", prefix, p, i)] = true
			} else {
				wantRetried[fmt.Sprintf("%s-p%d-m%d", prefix, p, i)] = true
			}
			values[i] = fmt.Sprintf("%s-p%d-m%d", prefix, p, i)
		}
		produceToPartition(t, broker, topic, p, values...)
	}

	require.Eventually(t, func() bool { return len(handler.snapshot()) >= len(wantRetried) },
		60*time.Second, 500*time.Millisecond, "every retryable message must come back through the retry topic")

	// every retryable message went through the shared producer, arrived once and succeeded once
	succeeded := handler.snapshot()
	for value := range wantRetried {
		assert.Equal(t, 1, succeeded[value], "%s must succeed exactly once", value)
	}
	assert.Len(t, succeeded, len(wantRetried), "poison messages must not reach the retry consumer")

	// poison messages went straight to the dead letter topic, once each
	dead := collectValues(t, broker, dlTopic, len(wantDeadLetter), 20*time.Second)
	assert.ElementsMatch(t, keys(wantDeadLetter), dead)
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
