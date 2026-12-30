//Following this ->  https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md

package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/consumer"
	"golang.org/x/sync/errgroup"
)

const (
	kafkaConsumerManagerKey = "kafka-consumer-manager"
)

type KafkaConsumerManager struct {
	mainConsumers  []*consumer.KafkaConsumer
	retryConsumers []*consumer.KafkaConsumer
	producers      map[string]*kafka.Producer // shared by every consumer, one per security protocol
	logger         *slog.Logger
}

func NewKafkaConsumerManager(
	serviceName string,
	cfg *config.KafkaConfig,
	registry map[string]consumer.MessageHandler,
	loggerFactory func(string) *slog.Logger) (*KafkaConsumerManager, error) {
	logger := loggerFactory(kafkaConsumerManagerKey)

	var consumers []*consumer.KafkaConsumer
	var retryConsumers []*consumer.KafkaConsumer

	// validate the whole config before building any kafka client
	handlers := make([]consumer.MessageHandler, len(*cfg.Consumer))
	concurrencies := make([]int, len(*cfg.Consumer))
	for i, consumerConfig := range *cfg.Consumer {
		handler, ok := registry[consumerConfig.Name]
		if !ok {
			return nil, fmt.Errorf("no handler registered for key: %s", consumerConfig.Name)
		}
		handlers[i] = handler

		concurrency, err := consumer.GetConcurrencyOrDefault(&consumerConfig)
		if err != nil {
			return nil, fmt.Errorf("invalid concurrency for consumer %s: %w", consumerConfig.Name, err)
		}
		concurrencies[i] = concurrency
	}

	// kafka.Producer is safe for concurrent use, so every consumer publishing to retry/DL topics shares one per
	// security protocol instead of opening its own connections.
	producers := map[string]*kafka.Producer{}
	closeAll := func() {
		for _, c := range append(append([]*consumer.KafkaConsumer{}, consumers...), retryConsumers...) {
			c.Close()
		}
		for _, p := range producers {
			p.Close()
		}
	}
	producerFor := func(consumerConfig *config.KafkaConsumerConfig) (*kafka.Producer, error) {
		protocol := consumer.GetSecurityProtocolOrDefault(consumerConfig)
		if p, ok := producers[protocol]; ok {
			return p, nil
		}
		p, err := consumer.NewErrorTopicProducer(cfg, consumerConfig)
		if err != nil {
			return nil, err
		}
		producers[protocol] = p
		return p, nil
	}

	for i, consumerConfig := range *cfg.Consumer {
		producer, err := producerFor(&consumerConfig)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("failed to create producer for consumer %s: %w", consumerConfig.Name, err)
		}

		for index := 0; index < concurrencies[i]; index++ {
			c, err := consumer.NewKafkaConsumerWithIndex(cfg, &consumerConfig, serviceName, handlers[i], false, loggerFactory, index, consumer.WithProducer(producer))
			if err != nil {
				closeAll()
				return nil, fmt.Errorf("failed to create consumer %s (index %d): %w", consumerConfig.Name, index, err)
			}

			consumers = append(consumers, c)
		}

		consumerRetry, err := consumer.NewKafkaConsumer(cfg, &consumerConfig, serviceName, handlers[i], true, loggerFactory, consumer.WithProducer(producer))
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("failed to create retry consumer %s: %w", consumerConfig.Name, err)
		}

		retryConsumers = append(retryConsumers, consumerRetry)
	}

	return &KafkaConsumerManager{mainConsumers: consumers, retryConsumers: retryConsumers, producers: producers, logger: logger}, nil
}

func (km *KafkaConsumerManager) StartConsumers(ctx context.Context) error {
	group, groupCtx := errgroup.WithContext(ctx)

	for _, c := range km.mainConsumers {
		mainConsumer := c
		group.Go(func() error {
			return km.runConsumer(groupCtx, mainConsumer.TopicName, mainConsumer.Run)
		})
	}

	for _, c := range km.retryConsumers {
		retryConsumer := c
		group.Go(func() error {
			return km.runConsumer(groupCtx, retryConsumer.OnErrorTopicName, retryConsumer.Run)
		})
	}

	err := group.Wait()

	// every consumer has returned, so nothing publishes through the shared producers anymore
	km.closeProducers()

	if err != nil {
		return err
	}

	km.logger.Info("all consumers stopped")
	return nil
}

func (km *KafkaConsumerManager) closeProducers() {
	for _, p := range km.producers {
		p.Close()
	}
}

func (km *KafkaConsumerManager) runConsumer(
	ctx context.Context,
	topicName string,
	runFunc func(context.Context) error,
) error {
	err := runFunc(ctx)

	if err != nil && !errors.Is(err, context.Canceled) {
		km.logger.Error("consumer fatal error",
			slog.String("topic", topicName),
			slog.Any("error", err))
		return fmt.Errorf("consumer %s failed: %w", topicName, err)
	}

	km.logger.Info("consumer stopped", slog.String("topic", topicName))
	return nil
}
