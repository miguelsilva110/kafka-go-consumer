package domain

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
)

func TestDecodeError_Error(t *testing.T) {
	inner := errors.New("inner error")
	err := NewDecodeError("failed to decode message", inner)

	assert.Contains(t, err.Error(), "failed to decode message")
	assert.Contains(t, err.Error(), "inner error")
}

func TestDecodeError_Unwrap(t *testing.T) {
	inner := errors.New("inner error")
	err := NewDecodeError("failed to decode message", inner)

	assert.True(t, errors.Is(err, inner))
}

func TestDecodeError_IsRetryable(t *testing.T) {
	err := NewDecodeError("failed to decode message", errors.New("inner"))

	assert.False(t, err.IsRetryable())
}

func TestIsRetryable_PlainError_ReturnsTrue(t *testing.T) {
	err := errors.New("some error")

	assert.True(t, IsRetryable(err))
}

func TestIsRetryable_DecodeError_ReturnsFalse(t *testing.T) {
	err := NewDecodeError("failed to decode", errors.New("inner"))

	assert.False(t, IsRetryable(err))
}

func TestIsRetryable_WrappedDecodeError_ReturnsFalse(t *testing.T) {
	inner := NewDecodeError("failed to decode", errors.New("inner"))
	wrapped := errors.Join(inner, errors.New("other"))

	assert.False(t, IsRetryable(wrapped))
}

func TestWithMessageMetadata_StoresTimestamp(t *testing.T) {
	ts := time.Date(2025, 1, 15, 10, 0, 0, 0, time.UTC)
	topic := "test-topic"
	msg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic},
		Timestamp:      ts,
	}

	ctx := WithMessageMetadata(context.Background(), msg)

	meta, ok := MessageMetadataFromContext(ctx)
	assert.True(t, ok)
	assert.Equal(t, ts, meta.Timestamp)
}
