package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/domain"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func newMetricsTestConsumer(t *testing.T, isRetry bool) (*KafkaConsumer, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")

	routed, readErrors, commitErrors, err := newErrorPathMetrics(meter)
	require.NoError(t, err)

	c := &KafkaConsumer{
		logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		TopicName:           "orders",
		OnErrorTopicName:    "orders-svc-retry",
		DeadLetterTopicName: "orders-svc-retry-deadletter",
		isRetryConsumer:     isRetry,
		maxRetries:          5,
		consumerIndex:       1,
		messagesRouted:      routed,
		readErrors:          readErrors,
		commitErrors:        commitErrors,
	}
	if isRetry {
		c.TopicName = "orders-svc-retry"
		c.OnErrorTopicName = c.DeadLetterTopicName
	}
	return c, reader
}

func collect(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	return rm
}

func TestRecordRouted_DeadLetterFlagFollowsReason(t *testing.T) {
	retryable := errors.New("db down")
	nonRetryable := domain.NewDecodeError("bad payload", errors.New("eof"))

	tests := []struct {
		name           string
		isRetry        bool
		err            error
		retryCount     int
		wantReason     string
		wantDeadLetter bool
	}{
		{"first failure", false, retryable, 0, "first failure", false},
		{"retry failed", true, retryable, 2, "retry failed", false},
		{"non-retryable error", false, nonRetryable, 0, "non-retryable error", true},
		{"max retries reached", true, retryable, 5, "max retries reached", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, reader := newMetricsTestConsumer(t, tt.isRetry)
			target, reason := c.errorTopicFor(tt.err, tt.retryCount)
			require.Equal(t, tt.wantReason, reason)

			c.recordRouted(context.Background(), target, reason)

			sum := findSum(t, collect(t, reader), "kafka.consumer.messages.routed")
			require.Len(t, sum.DataPoints, 1)
			dp := sum.DataPoints[0]
			assert.Equal(t, int64(1), dp.Value)
			assertAttr(t, dp.Attributes, "topic", attribute.StringValue(c.TopicName))
			assertAttr(t, dp.Attributes, "target_topic", attribute.StringValue(target))
			assertAttr(t, dp.Attributes, "reason", attribute.StringValue(reason))
			assertAttr(t, dp.Attributes, "is_dead_letter", attribute.BoolValue(tt.wantDeadLetter))
			assertAttr(t, dp.Attributes, "consumer_index", attribute.Int64Value(1))
		})
	}
}

func TestHandleReadError_CountsNonFatalErrors(t *testing.T) {
	c, reader := newMetricsTestConsumer(t, false)

	assert.True(t, c.handleReadError(context.Background(), kafka.NewError(kafka.ErrTransport, "broker down", false)))
	assert.True(t, c.handleReadError(context.Background(), errors.New("something else")))

	sum := findSum(t, collect(t, reader), "kafka.consumer.read.errors")
	require.Len(t, sum.DataPoints, 2)
	codes := map[string]int64{}
	for _, dp := range sum.DataPoints {
		v, _ := dp.Attributes.Value("error_code")
		codes[v.AsString()] = dp.Value
		assertAttr(t, dp.Attributes, "topic", attribute.StringValue("orders"))
		assertAttr(t, dp.Attributes, "consumer_index", attribute.Int64Value(1))
	}
	assert.Equal(t, map[string]int64{kafka.ErrTransport.String(): 1, "unknown": 1}, codes)
}

func TestHandleReadError_IgnoresTimeoutsAndPartitionEOF(t *testing.T) {
	c, reader := newMetricsTestConsumer(t, false)

	assert.True(t, c.handleReadError(context.Background(), kafka.NewError(kafka.ErrTimedOut, "timeout", false)))
	assert.True(t, c.handleReadError(context.Background(), kafka.NewError(kafka.ErrPartitionEOF, "eof", false)))

	assertNoDataPoints(t, collect(t, reader), "kafka.consumer.read.errors")
}

func TestRecordCommitError_TagsAlreadyRouted(t *testing.T) {
	c, reader := newMetricsTestConsumer(t, false)

	c.recordCommitError(context.Background(), true)
	c.recordCommitError(context.Background(), false)
	c.recordCommitError(context.Background(), false)

	sum := findSum(t, collect(t, reader), "kafka.consumer.commit.errors")
	got := map[bool]int64{}
	for _, dp := range sum.DataPoints {
		v, ok := dp.Attributes.Value("already_routed")
		require.True(t, ok)
		got[v.AsBool()] = dp.Value
		assertAttr(t, dp.Attributes, "topic", attribute.StringValue("orders"))
		assertAttr(t, dp.Attributes, "consumer_index", attribute.Int64Value(1))
	}
	assert.Equal(t, map[bool]int64{true: 1, false: 2}, got)
}

func assertNoDataPoints(t *testing.T, rm metricdata.ResourceMetrics, name string) {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				s, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				assert.Empty(t, s.DataPoints)
			}
		}
	}
}
