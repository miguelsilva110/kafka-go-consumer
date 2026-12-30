package consumer

import (
	"context"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/hamba/avro/v2/registry"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/domain"
)

type MessageHandler interface {
	Handle(ctx context.Context, msg *kafka.Message) error
}

type MessageMiddleware func(next MessageHandler) MessageHandler

type messageHandlerFunc func(ctx context.Context, msg *kafka.Message) error

func (f messageHandlerFunc) Handle(ctx context.Context, msg *kafka.Message) error {
	return f(ctx, msg)
}

func ChainMiddleware(handler MessageHandler, middlewares ...MessageMiddleware) MessageHandler {
	for i := len(middlewares) - 1; i >= 0; i-- {
		handler = middlewares[i](handler)
	}
	return handler
}

func TypedMiddleware[V any](
	decoder *registry.Decoder,
	factory func() *V,
	handler func(context.Context, *V) error,
) MessageHandler {
	return messageHandlerFunc(func(ctx context.Context, msg *kafka.Message) error {
		message := factory()
		if err := decoder.Decode(ctx, msg.Value, message); err != nil {
			return domain.NewDecodeError("failed to decode message", err)
		}
		return handler(ctx, message)
	})
}
