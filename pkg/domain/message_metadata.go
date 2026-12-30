package domain

import (
	"context"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type MessageMetadata struct {
	Timestamp time.Time
}

type messageMetadataKey struct{}

func WithMessageMetadata(ctx context.Context, msg *kafka.Message) context.Context {
	return context.WithValue(ctx, messageMetadataKey{}, MessageMetadata{
		Timestamp: msg.Timestamp,
	})
}

func MessageMetadataFromContext(ctx context.Context) (MessageMetadata, bool) {
	m, ok := ctx.Value(messageMetadataKey{}).(MessageMetadata)
	return m, ok
}
