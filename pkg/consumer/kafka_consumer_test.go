package consumer

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
)

func TestBuildRetryHeaders_FirstRetry(t *testing.T) {
	topic := "test-topic"
	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic},
		Headers: []kafka.Header{
			{Key: "custom-header", Value: []byte("custom-value")},
		},
	}

	consumer := &KafkaConsumer{}
	processingErr := errors.New("test error")
	scheduledTime := time.Date(2025, 12, 17, 10, 0, 0, 0, time.UTC)

	headers := consumer.buildRetryHeaders(msg, 1, processingErr, scheduledTime)

	assert.Len(t, headers, 7)

	headerMap := make(map[string]string)
	for _, h := range headers {
		headerMap[h.Key] = string(h.Value)
	}

	assert.Equal(t, "test-topic", headerMap[XOriginalTopicHeader])
	assert.Equal(t, "1", headerMap[XRetryCountHeader])
	assert.Equal(t, "2025-12-17T10:00:00Z", headerMap[XScheduledTimeHeader])
	assert.Equal(t, "test error", headerMap[XExceptionMessageHeader])
	assert.Equal(t, "*errors.errorString", headerMap[XExceptionTypeHeader])
	assert.Contains(t, headerMap, XFailedTimestampHeader)
	assert.Equal(t, "custom-value", headerMap["custom-header"])
}

func TestBuildRetryHeaders_SubsequentRetry(t *testing.T) {
	topic := "test-topic"
	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic},
		Headers: []kafka.Header{
			{Key: XOriginalTopicHeader, Value: []byte("original-topic")},
			{Key: XRetryCountHeader, Value: []byte("2")},
			{Key: XExceptionMessageHeader, Value: []byte("old error")},
		},
	}

	consumer := &KafkaConsumer{}
	processingErr := errors.New("new error")
	scheduledTime := time.Date(2025, 12, 17, 10, 30, 0, 0, time.UTC)

	headers := consumer.buildRetryHeaders(msg, 3, processingErr, scheduledTime)

	headerMap := make(map[string]string)
	for _, h := range headers {
		headerMap[h.Key] = string(h.Value)
	}

	assert.Equal(t, "original-topic", headerMap[XOriginalTopicHeader])
	assert.Equal(t, "3", headerMap[XRetryCountHeader])
	assert.Equal(t, "new error", headerMap[XExceptionMessageHeader])

	retryCountOccurrences := 0
	for _, h := range headers {
		if h.Key == XRetryCountHeader {
			retryCountOccurrences++
		}
	}
	assert.Equal(t, 1, retryCountOccurrences, "retry count header should appear only once")
}

func TestGetCurrentRetryCount_WithHeader(t *testing.T) {
	headers := []kafka.Header{
		{Key: "other-header", Value: []byte("value")},
		{Key: XRetryCountHeader, Value: []byte("3")},
	}

	consumer := &KafkaConsumer{}
	count := consumer.getCurrentRetryCount(headers)

	assert.Equal(t, 3, count)
}

func TestGetOriginalTopic_WithHeader(t *testing.T) {
	headers := []kafka.Header{
		{Key: XOriginalTopicHeader, Value: []byte("original-topic")},
		{Key: "other-header", Value: []byte("value")},
	}

	consumer := &KafkaConsumer{}
	topic := consumer.getOriginalTopic(headers)

	assert.Equal(t, "original-topic", topic)
}

func TestExtractTraceContext_WithTraceparent(t *testing.T) {
	headers := []kafka.Header{
		{Key: "traceparent", Value: []byte("00-trace-id-span-id-01")},
		{Key: "other-header", Value: []byte("value")},
	}

	consumer := &KafkaConsumer{}
	ctx := context.Background()

	resultCtx := consumer.extractTraceContext(ctx, headers)

	assert.NotNil(t, resultCtx)
}

func TestGetCurrentRetryCount_Value(t *testing.T) {
	headers := []kafka.Header{
		{Key: XRetryCountHeader, Value: []byte("5")},
	}

	consumer := &KafkaConsumer{}
	count := consumer.getCurrentRetryCount(headers)

	assert.Equal(t, 5, count)
}

func newTestConsumerArgs() (*config.KafkaConfig, *config.KafkaConsumerConfig, MessageHandler, func(string) *slog.Logger) {
	cfg := &config.KafkaConfig{BootstrapServers: "localhost:9092"}
	consumerCfg := &config.KafkaConsumerConfig{Name: "c", Topic: "t", GroupID: "g"}
	handler := messageHandlerFunc(func(context.Context, *kafka.Message) error { return nil })
	loggerFactory := func(string) *slog.Logger { return slog.New(slog.NewTextHandler(os.Stdout, nil)) }
	return cfg, consumerCfg, handler, loggerFactory
}

func TestNewKafkaConsumerWithIndex_SetsIndex(t *testing.T) {
	cfg, consumerCfg, handler, loggerFactory := newTestConsumerArgs()

	c, err := NewKafkaConsumerWithIndex(cfg, consumerCfg, "svc", handler, false, loggerFactory, 2)

	assert.NoError(t, err)
	t.Cleanup(func() { _ = c.consumerClient.Close(); c.onErrorProducerClient.Close() })
	assert.Equal(t, 2, c.consumerIndex)
}

func TestNewKafkaConsumer_DefaultIndexIsZero(t *testing.T) {
	cfg, consumerCfg, handler, loggerFactory := newTestConsumerArgs()

	c, err := NewKafkaConsumer(cfg, consumerCfg, "svc", handler, false, loggerFactory)

	assert.NoError(t, err)
	t.Cleanup(func() { _ = c.consumerClient.Close(); c.onErrorProducerClient.Close() })
	assert.Equal(t, 0, c.consumerIndex)
}
