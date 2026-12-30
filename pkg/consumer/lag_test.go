package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type fakeOffsetQuerier struct {
	mu         sync.Mutex
	topic      string
	partitions []int32
	high       map[int32]int64
	position   map[int32]int64
	err        error
}

func (f *fakeOffsetQuerier) Assignment() ([]kafka.TopicPartition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := make([]kafka.TopicPartition, len(f.partitions))
	for i, p := range f.partitions {
		out[i] = kafka.TopicPartition{Topic: &f.topic, Partition: p}
	}
	return out, nil
}

func (f *fakeOffsetQuerier) QueryWatermarkOffsets(_ string, partition int32, _ int) (int64, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, 0, f.err
	}
	return 0, f.high[partition], nil
}

func (f *fakeOffsetQuerier) Position(partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := make([]kafka.TopicPartition, len(partitions))
	for i, tp := range partitions {
		tp.Offset = kafka.Offset(f.position[tp.Partition])
		out[i] = tp
	}
	return out, nil
}

func (f *fakeOffsetQuerier) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func newTestLagObserver(q offsetQuerier) *lagObserver {
	return newLagObserver(q, "group", "orders", false, 2, 10*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestLagObserver_Refresh_ComputesLagPerPartition(t *testing.T) {
	q := &fakeOffsetQuerier{
		topic:      "orders",
		partitions: []int32{0, 1},
		high:       map[int32]int64{0: 100, 1: 50},
		position:   map[int32]int64{0: 90, 1: 50},
	}
	o := newTestLagObserver(q)

	o.refresh()

	lag, assigned := o.snapshot()
	assert.Equal(t, map[int32]int64{0: 10, 1: 0}, lag)
	assert.Equal(t, 2, assigned)
}

func TestLagObserver_Refresh_ClampsNegativeLagToZero(t *testing.T) {
	q := &fakeOffsetQuerier{
		topic:      "orders",
		partitions: []int32{0},
		high:       map[int32]int64{0: 10},
		position:   map[int32]int64{0: 12},
	}
	o := newTestLagObserver(q)

	o.refresh()

	lag, _ := o.snapshot()
	assert.Equal(t, int64(0), lag[0])
}

// Before the first fetch librdkafka reports an invalid (negative) position; high - position would invent a huge lag.
func TestLagObserver_Refresh_SkipsPartitionWithUnknownPosition(t *testing.T) {
	q := &fakeOffsetQuerier{
		topic:      "orders",
		partitions: []int32{0, 1},
		high:       map[int32]int64{0: 10, 1: 10},
		position:   map[int32]int64{0: int64(kafka.OffsetInvalid), 1: 4},
	}
	o := newTestLagObserver(q)

	o.refresh()

	lag, assigned := o.snapshot()
	assert.Equal(t, map[int32]int64{1: 6}, lag)
	assert.Equal(t, 2, assigned)
}

func TestLagObserver_Refresh_KeepsPreviousSnapshotOnError(t *testing.T) {
	q := &fakeOffsetQuerier{
		topic:      "orders",
		partitions: []int32{0},
		high:       map[int32]int64{0: 100},
		position:   map[int32]int64{0: 60},
	}
	o := newTestLagObserver(q)
	o.refresh()

	q.setErr(errors.New("broker unavailable"))
	o.refresh()

	lag, assigned := o.snapshot()
	assert.Equal(t, map[int32]int64{0: 40}, lag)
	assert.Equal(t, 1, assigned)
}

func TestLagObserver_Run_StopsOnContextCancel(t *testing.T) {
	q := &fakeOffsetQuerier{topic: "orders", partitions: []int32{0}, high: map[int32]int64{0: 5}, position: map[int32]int64{0: 1}}
	o := newTestLagObserver(q)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		o.run(ctx)
		close(done)
	}()

	assert.Eventually(t, func() bool {
		lag, _ := o.snapshot()
		return lag[0] == 4
	}, time.Second, 5*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("run did not return after context cancel")
	}
}

func TestLagObserver_Observe_ReportsGauges(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")

	q := &fakeOffsetQuerier{topic: "orders", partitions: []int32{3}, high: map[int32]int64{3: 20}, position: map[int32]int64{3: 15}}
	o := newTestLagObserver(q)
	require.NoError(t, o.register(meter))
	o.refresh()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	lag := findGauge(t, rm, "kafka.consumer.lag")
	require.Len(t, lag.DataPoints, 1)
	assert.Equal(t, int64(5), lag.DataPoints[0].Value)
	assertAttr(t, lag.DataPoints[0].Attributes, "topic", attribute.StringValue("orders"))
	assertAttr(t, lag.DataPoints[0].Attributes, "partition", attribute.Int64Value(3))
	assertAttr(t, lag.DataPoints[0].Attributes, "group_id", attribute.StringValue("group"))
	assertAttr(t, lag.DataPoints[0].Attributes, "consumer_index", attribute.Int64Value(2))
	assertAttr(t, lag.DataPoints[0].Attributes, "is_retry", attribute.BoolValue(false))

	assigned := findGauge(t, rm, "kafka.consumer.assigned.partitions")
	require.Len(t, assigned.DataPoints, 1)
	assert.Equal(t, int64(1), assigned.DataPoints[0].Value)
	_, hasPartition := assigned.DataPoints[0].Attributes.Value("partition")
	assert.False(t, hasPartition)
}

func TestLagObserver_Unregister_StopsReporting(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")

	q := &fakeOffsetQuerier{topic: "orders", partitions: []int32{0}, high: map[int32]int64{0: 2}, position: map[int32]int64{0: 1}}
	o := newTestLagObserver(q)
	require.NoError(t, o.register(meter))
	o.refresh()
	o.unregister()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[int64]); ok {
				assert.Empty(t, g.DataPoints, "metric %s still reported after unregister", m.Name)
			}
		}
	}
}

func findGauge(t *testing.T, rm metricdata.ResourceMetrics, name string) metricdata.Gauge[int64] {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				g, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok, "%s is %T, want Gauge[int64]", name, m.Data)
				return g
			}
		}
	}
	t.Fatalf("metric %s not found", name)
	return metricdata.Gauge[int64]{}
}

func findSum(t *testing.T, rm metricdata.ResourceMetrics, name string) metricdata.Sum[int64] {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				s, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok, "%s is %T, want Sum[int64]", name, m.Data)
				return s
			}
		}
	}
	t.Fatalf("metric %s not found", name)
	return metricdata.Sum[int64]{}
}

func assertAttr(t *testing.T, set attribute.Set, key string, want attribute.Value) {
	t.Helper()
	got, ok := set.Value(attribute.Key(key))
	require.True(t, ok, "attribute %s missing", key)
	assert.Equal(t, want, got, "attribute %s", key)
}
