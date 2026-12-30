// following these for span, context tracing,and messaging
// https://opentelemetry.io/docs/concepts/signals/traces/#span-kind
// https://opentelemetry.io/docs/specs/semconv/messaging/
// https://opentelemetry.io/docs/concepts/context-propagation/

package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
	"github.com/miguelsilva110/kafka-go-consumer/pkg/domain"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	XRetryCountHeader                 = "x-retry-count"
	XExceptionMessageHeader           = "x-exception-message"
	XExceptionTypeHeader              = "x-exception-type"
	XFailedTimestampHeader            = "x-failed-timestamp"
	XOriginalTopicHeader              = "x-original-topic"
	XScheduledTimeHeader              = "x-scheduled-time"
	BootstrapServersKafkaKey          = "bootstrap.servers"
	SecurityProtocolKafkaKey          = "security.protocol"
	DefaultSecurityProtocolKafkaValue = "SSL"
	DefaultAutoOffsetReset            = "earliest"
	DefaultMessageConsumptionTimeout  = "3s"
	DefaultPollInterval               = 200 * time.Millisecond
	DefaultPollRetryInterval          = 1000 * time.Millisecond
	DefaultMaxRetries                 = 5
	DefaultRetryDelay                 = 30 * time.Second
	DefaultBackOffDelay               = 30 * time.Second
	DefaultConcurrency                = 1
	kafkaConsumerKey                  = "kafka-consumer"
)

type KafkaConsumer struct {
	consumerClient            *kafka.Consumer
	onErrorProducerClient     *kafka.Producer
	handler                   MessageHandler
	logger                    *slog.Logger
	TopicName                 string
	OnErrorTopicName          string        // retry || DL
	DeadLetterTopicName       string        // always the retry consumer's error topic
	pollInterval              time.Duration // custom or default 200ms for main, 1000ms for retry
	maxRetries                int           // custom or default 5
	retryDelay                time.Duration // custom or default 30s
	messageConsumptionTimeout time.Duration // custom or default 3s
	isRetryConsumer           bool
	consumerIndex             int  // worker index when topic concurrency > 1
	ownsProducer              bool // false when the producer is shared and owned by the caller

	kafkaTracer trace.Tracer
	kafkaMeter  metric.Meter
	// Metrics
	processingDuration metric.Float64Histogram
	messagesProcessed  metric.Int64Counter
	processingErrors   metric.Int64Counter
	messagesRouted     metric.Int64Counter
	readErrors         metric.Int64Counter
	commitErrors       metric.Int64Counter

	lagObserver *lagObserver
}

// ConsumerOption customizes a KafkaConsumer.
type ConsumerOption func(*consumerOptions)

type consumerOptions struct {
	producer        *kafka.Producer
	lagPollInterval time.Duration
}

// WithLagPollInterval sets how often consumer lag is queried from the broker. Defaults to DefaultLagPollInterval.
func WithLagPollInterval(d time.Duration) ConsumerOption {
	return func(o *consumerOptions) { o.lagPollInterval = d }
}

// WithProducer makes the consumer publish retry/DL messages through the given producer instead of creating its own.
// A kafka.Producer is safe for concurrent use, so one producer can serve many consumers.
// The caller owns the producer and must close it after every consumer using it has stopped.
func WithProducer(producer *kafka.Producer) ConsumerOption {
	return func(o *consumerOptions) { o.producer = producer }
}

// NewErrorTopicProducer creates the producer used to publish messages to the retry/DL topics.
func NewErrorTopicProducer(cfg *config.KafkaConfig, consumerCfg *config.KafkaConsumerConfig) (*kafka.Producer, error) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		BootstrapServersKafkaKey: cfg.BootstrapServers,
		SecurityProtocolKafkaKey: GetSecurityProtocolOrDefault(consumerCfg),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka producer client: %w", err)
	}
	return producer, nil
}

func NewKafkaConsumer(
	cfg *config.KafkaConfig,
	consumerCfg *config.KafkaConsumerConfig,
	serviceName string,
	handler MessageHandler,
	isRetryConsumer bool,
	loggerFactory func(string) *slog.Logger,
	opts ...ConsumerOption,
) (*KafkaConsumer, error) {
	return NewKafkaConsumerWithIndex(cfg, consumerCfg, serviceName, handler, isRetryConsumer, loggerFactory, 0, opts...)
}

func NewKafkaConsumerWithIndex(
	cfg *config.KafkaConfig,
	consumerCfg *config.KafkaConsumerConfig,
	serviceName string,
	handler MessageHandler,
	isRetryConsumer bool,
	loggerFactory func(string) *slog.Logger,
	consumerIndex int,
	opts ...ConsumerOption,
) (*KafkaConsumer, error) {
	options := consumerOptions{lagPollInterval: DefaultLagPollInterval}
	for _, opt := range opts {
		opt(&options)
	}

	topicName, errorTopicName := GetTopicNameAndErrorTopicName(consumerCfg, serviceName, isRetryConsumer)
	logger := loggerFactory(kafkaConsumerKey).With(
		"topic", topicName,
		"consumer_index", consumerIndex,
	)

	// everything that can fail without a kafka client is resolved first, so a bad config never leaves clients open
	pollInterval, err := GetPollIntervalOrDefault(consumerCfg, isRetryConsumer)
	if err != nil {
		return nil, fmt.Errorf("failed to get poll interval: %w", err)
	}

	maxRetries, retryDelay, err := GetMaxRetriesAndRetryDelayOrDefault(consumerCfg, isRetryConsumer)
	if err != nil {
		return nil, fmt.Errorf("failed to get max retries and retry delay: %w", err)
	}
	messageConsumptionTimeout, err := GetMessageConsumptionTimeoutOrDefault(consumerCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to get message consumption timeout: %w", err)
	}

	tracer := otel.Tracer(kafkaConsumerKey)
	meter := otel.Meter(kafkaConsumerKey)

	processingDuration, err := meter.Float64Histogram(
		"kafka.consumer.message.duration",
		metric.WithDescription("Duration of message processing in seconds"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create processing duration metric: %w", err)
	}

	messagesProcessed, err := meter.Int64Counter(
		"kafka.consumer.messages.processed",
		metric.WithDescription("Total number of messages processed"),
		metric.WithUnit("{message}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create messages processed metric: %w", err)
	}

	processingErrors, err := meter.Int64Counter(
		"kafka.consumer.messages.errors",
		metric.WithDescription("Total number of message processing errors"),
		metric.WithUnit("{error}"),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create processing errors metric: %w", err)
	}

	messagesRouted, readErrors, commitErrors, err := newErrorPathMetrics(meter)
	if err != nil {
		return nil, err
	}

	consumerClient, err := kafka.NewConsumer(&kafka.ConfigMap{
		BootstrapServersKafkaKey: cfg.BootstrapServers,
		"group.id":               consumerCfg.GroupID,
		"auto.offset.reset":      GetAutoOffsetResetOrDefault(consumerCfg),
		"enable.auto.commit":     "false", // disabled auto commit
		SecurityProtocolKafkaKey: GetSecurityProtocolOrDefault(consumerCfg),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka consumer client: %w", err)
	}

	producer, ownsProducer := options.producer, false
	if producer == nil {
		producer, err = NewErrorTopicProducer(cfg, consumerCfg)
		if err != nil {
			_ = consumerClient.Close()
			return nil, err
		}
		ownsProducer = true
	}

	lag := newLagObserver(consumerClient, consumerCfg.GroupID, topicName, isRetryConsumer, consumerIndex, options.lagPollInterval, logger)
	if err := lag.register(meter); err != nil {
		_ = consumerClient.Close()
		if ownsProducer {
			producer.Close()
		}
		return nil, err
	}

	return &KafkaConsumer{
		consumerClient:            consumerClient,
		onErrorProducerClient:     producer,
		handler:                   handler,
		logger:                    logger,
		TopicName:                 topicName,
		OnErrorTopicName:          errorTopicName,
		DeadLetterTopicName:       GetDeadLetterTopicName(consumerCfg, serviceName),
		pollInterval:              pollInterval,
		maxRetries:                maxRetries,
		retryDelay:                retryDelay,
		messageConsumptionTimeout: messageConsumptionTimeout,
		isRetryConsumer:           isRetryConsumer,
		consumerIndex:             consumerIndex,
		ownsProducer:              ownsProducer,

		kafkaTracer:        tracer,
		kafkaMeter:         meter,
		processingDuration: processingDuration,
		messagesProcessed:  messagesProcessed,
		processingErrors:   processingErrors,
		messagesRouted:     messagesRouted,
		readErrors:         readErrors,
		commitErrors:       commitErrors,
		lagObserver:        lag,
	}, nil
}

func newErrorPathMetrics(meter metric.Meter) (routed, readErrors, commitErrors metric.Int64Counter, err error) {
	routed, err = meter.Int64Counter(
		"kafka.consumer.messages.routed",
		metric.WithDescription("Total number of failed messages sent to the retry or dead letter topic"),
		metric.WithUnit("{message}"),
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create messages routed metric: %w", err)
	}

	readErrors, err = meter.Int64Counter(
		"kafka.consumer.read.errors",
		metric.WithDescription("Total number of non-fatal errors returned while reading from kafka"),
		metric.WithUnit("{error}"),
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create read errors metric: %w", err)
	}

	commitErrors, err = meter.Int64Counter(
		"kafka.consumer.commit.errors",
		metric.WithDescription("Total number of failed offset commits"),
		metric.WithUnit("{error}"),
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create commit errors metric: %w", err)
	}
	return routed, readErrors, commitErrors, nil
}

// Close releases the kafka clients. It is safe to call more than once and it is called when Run returns.
// A producer passed with WithProducer is left open because the caller owns it.
func (c *KafkaConsumer) Close() {
	if c.lagObserver != nil {
		c.lagObserver.unregister()
	}
	_ = c.consumerClient.Close()
	if c.ownsProducer {
		c.onErrorProducerClient.Close()
	}
}

func (c *KafkaConsumer) Run(ctx context.Context) error {
	if err := c.consumerClient.Subscribe(c.TopicName, nil); err != nil {
		return fmt.Errorf("failed to subscribe to topic %s: %w", c.TopicName, err)
	}
	defer c.Close()

	// the lag goroutine calls into the consumer client, so it must be stopped before Close destroys the client;
	// deferred after Close, this runs first
	lagCtx, stopLag := context.WithCancel(ctx)
	lagDone := make(chan struct{})
	go func() {
		defer close(lagDone)
		c.lagObserver.run(lagCtx)
	}()
	defer func() {
		stopLag()
		<-lagDone
	}()

	c.logger.Info("consumer started", slog.String("topic", c.TopicName))

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("shutdown signal received, closing consumer", slog.String("topic", c.TopicName))
			return ctx.Err()
		default:
		}

		msg, err := c.consumerClient.ReadMessage(c.pollInterval)
		if err != nil {
			if c.handleReadError(ctx, err) {
				continue
			}
			return err
		}

		for {
			if err := c.handleMessage(ctx, msg); err != nil {
				c.logger.Error("handleMessage error causing backoff",
					slog.Any("error", err),
					slog.Duration("backoff", DefaultBackOffDelay),
					slog.String("error_type", fmt.Sprintf("%T", err)),
				)

				select {
				case <-time.After(DefaultBackOffDelay):
					// kafka error (commit, publishing to retry/dl etc...): default 30s backoff
					// for now this is done this way, since it is rare to happen some commit error
					continue
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			break
		}
	}
}

func (c *KafkaConsumer) handleReadError(ctx context.Context, err error) bool {
	errorCode := "unknown"
	var kErr kafka.Error
	if errors.As(err, &kErr) {
		if kErr.Code() == kafka.ErrTimedOut || kErr.Code() == kafka.ErrPartitionEOF {
			return true
		}
		if kErr.IsFatal() {
			return false
		}
		errorCode = kErr.Code().String()
	}
	c.logger.Error("kafka read error", slog.Any("error", err))
	c.readErrors.Add(ctx, 1, metric.WithAttributes(
		attribute.String("topic", c.TopicName),
		attribute.String("error_code", errorCode),
		attribute.Int("consumer_index", c.consumerIndex),
	))
	return true
}

func (c *KafkaConsumer) recordRouted(ctx context.Context, targetTopic, reason string) {
	c.messagesRouted.Add(ctx, 1, metric.WithAttributes(
		attribute.String("topic", c.TopicName),
		attribute.String("target_topic", targetTopic),
		attribute.String("reason", reason),
		attribute.Bool("is_dead_letter", targetTopic == c.DeadLetterTopicName),
		attribute.Int("consumer_index", c.consumerIndex),
	))
}

func (c *KafkaConsumer) recordCommitError(ctx context.Context, alreadyRouted bool) {
	c.commitErrors.Add(ctx, 1, metric.WithAttributes(
		attribute.String("topic", c.TopicName),
		attribute.Bool("already_routed", alreadyRouted),
		attribute.Int("consumer_index", c.consumerIndex),
	))
}

func (c *KafkaConsumer) handleMessage(ctx context.Context, msg *kafka.Message) error {
	retryCount := c.getCurrentRetryCount(msg.Headers)

	// for retry consumer we pause the partition until the msg timestamp is after current time
	scheduledTime := c.getScheduledTime(msg.Headers)
	if c.isRetryConsumer && !scheduledTime.IsZero() && time.Now().Before(scheduledTime) {
		waitDuration := scheduledTime.Sub(time.Now())

		c.logger.Debug("message not ready, pausing partition",
			slog.Duration("wait", waitDuration),
			slog.Time("scheduled_time", scheduledTime))

		partitions := []kafka.TopicPartition{msg.TopicPartition}
		if err := c.consumerClient.Pause(partitions); err != nil {
			return fmt.Errorf("failed to pause partition: %w", err)
		}

		currentOffset := msg.TopicPartition

		// schedules a go routine to unpause partition after waitDuration
		go func() {
			select {
			case <-time.After(waitDuration):
				if err := c.consumerClient.Seek(currentOffset, 0); err != nil {
					c.logger.Error("failed to seek", slog.Any("error", err))
				}

				if err := c.consumerClient.Resume(partitions); err != nil {
					c.logger.Error("failed to resume partition", slog.Any("error", err))
					return
				}
				c.logger.Debug("partition resumed and seeked",
					slog.Int("partition", int(msg.TopicPartition.Partition)),
					slog.Int64("offset", int64(currentOffset.Offset)))
			case <-ctx.Done():
				c.logger.Info("context cancelled, goroutine exiting")
				return
			}
		}()

		// exit while message cant be processed, so we don't commit
		return nil
	}

	sentToErrorTopic := false

	if err := c.processMessage(ctx, msg); err != nil {
		if c.OnErrorTopicName != "" {
			targetTopic, reason := c.errorTopicFor(err, retryCount)
			c.logger.Warn("message failed, sending to error topic",
				slog.String("target_topic", targetTopic),
				slog.String("reason", reason),
				slog.Int("retry_count", retryCount),
				slog.Int("max_retries", c.maxRetries),
				slog.String("error_type", fmt.Sprintf("%T", err)),
				slog.Any("error", err))

			if sendErr := c.sendToErrorTopic(ctx, msg, targetTopic, retryCount+1, err); sendErr != nil {
				return fmt.Errorf("failed to send to error topic: %w", sendErr)
			}
			c.recordRouted(ctx, targetTopic, reason)

			sentToErrorTopic = true
		}
	}

	if _, err := c.consumerClient.CommitMessage(msg); err != nil {
		c.recordCommitError(ctx, sentToErrorTopic)
		// Already sent to retry/DL
		if sentToErrorTopic {
			c.logger.Warn("commit failed after sending to error topic, potential duplicate")
			return nil
		}

		// Message not sent anywhere - safe to retry
		return fmt.Errorf("failed to commit offset: %w", err)
	}
	return nil
}

// errorTopicFor decides where a failed message goes and why.
// Non-retryable errors and exhausted retries go straight to the dead letter topic.
func (c *KafkaConsumer) errorTopicFor(err error, retryCount int) (topic string, reason string) {
	switch {
	case c.isRetryConsumer && retryCount >= c.maxRetries:
		return c.DeadLetterTopicName, "max retries reached"
	case !domain.IsRetryable(err):
		return c.DeadLetterTopicName, "non-retryable error"
	case c.isRetryConsumer:
		return c.TopicName, "retry failed"
	default:
		return c.OnErrorTopicName, "first failure"
	}
}

func (c *KafkaConsumer) processMessage(ctx context.Context, msg *kafka.Message) error {
	ctx = c.extractTraceContext(ctx, msg.Headers)
	retryCount := c.getCurrentRetryCount(msg.Headers)

	ctx, span := c.kafkaTracer.Start(ctx, "kafka.process_message",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(*msg.TopicPartition.Topic),
			semconv.MessagingKafkaDestinationPartition(int(msg.TopicPartition.Partition)),
			semconv.MessagingKafkaMessageOffset(int(msg.TopicPartition.Offset)),
			attribute.Int("messaging.retry_count", retryCount),
			attribute.Int("consumer_index", c.consumerIndex),
		),
	)
	defer span.End()

	startTime := time.Now()

	// for now 3s default timeout, could be custom
	msgCtx, cancel := context.WithTimeout(ctx, c.messageConsumptionTimeout)
	defer cancel()

	attrs := metric.WithAttributes(
		attribute.String("topic", *msg.TopicPartition.Topic),
		attribute.Bool("is_retry", c.isRetryConsumer),
		attribute.Int("retry_count", retryCount),
		attribute.Int("consumer_index", c.consumerIndex),
	)

	msgCtx = domain.WithMessageMetadata(msgCtx, msg)
	if err := c.handler.Handle(msgCtx, msg); err != nil {
		duration := time.Since(startTime)

		span.RecordError(err)
		span.SetStatus(codes.Error, "handler failed")

		// error metric
		c.processingErrors.Add(ctx, 1, attrs)
		// duration metric
		c.processingDuration.Record(ctx, duration.Seconds(), attrs)

		c.logger.Error("handler failed to process message",
			slog.String("topic", *msg.TopicPartition.Topic),
			slog.Duration("duration", duration),
			slog.Any("error", err))
		return fmt.Errorf("handler failed: %w", err)
	}

	duration := time.Since(startTime)

	span.SetStatus(codes.Ok, "message processed successfully")

	// on success metrics
	c.messagesProcessed.Add(ctx, 1, attrs)
	c.processingDuration.Record(ctx, duration.Seconds(), attrs)

	c.logger.Debug("message processed successfully",
		slog.String("topic", *msg.TopicPartition.Topic),
		slog.Int("partition", int(msg.TopicPartition.Partition)),
		slog.Any("offset", msg.TopicPartition.Offset),
		slog.Duration("duration", duration))

	return nil
}

// If main topic send to retry
// If retry it will be sent to DL
func (c *KafkaConsumer) sendToErrorTopic(ctx context.Context, msg *kafka.Message, targetTopic string, retryCount int, processingErr error) error {
	ctx, span := c.kafkaTracer.Start(ctx, "kafka.send_to_error_topic",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(targetTopic),
			attribute.String("messaging.source_topic", c.TopicName),
			attribute.Int("messaging.retry_count", retryCount),
		),
	)
	defer span.End()

	var nextAttemptTime time.Time
	if c.isRetryConsumer && retryCount > c.maxRetries {
		nextAttemptTime = time.Now()
	} else {
		nextAttemptTime = time.Now().Add(c.retryDelay)
	}

	headers := c.buildRetryHeaders(msg, retryCount, processingErr, nextAttemptTime)

	kafkaMessage := &kafka.Message{
		Key:            msg.Key,
		TopicPartition: kafka.TopicPartition{Topic: &targetTopic, Partition: kafka.PartitionAny},
		Value:          msg.Value,
		Headers:        headers,
		Timestamp:      msg.Timestamp,
	}

	// Not closed on purpose: if we return early (timeout or cancel) the client still writes the delivery report
	// to this channel later, and sending on a closed channel panics. The buffer lets that write complete.
	deliveryChan := make(chan kafka.Event, 1)

	if err := c.onErrorProducerClient.Produce(kafkaMessage, deliveryChan); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to produce to error topic")
		return fmt.Errorf("failed to produce to error topic: %w", err)
	}

	select {
	case e := <-deliveryChan:
		m := e.(*kafka.Message)
		if m.TopicPartition.Error != nil {
			span.RecordError(m.TopicPartition.Error)
			span.SetStatus(codes.Error, "error topic delivery failed")
			return fmt.Errorf("error topic delivery failed: %w", m.TopicPartition.Error)
		}
		span.SetStatus(codes.Ok, "message sent to error topic")
		c.logger.Debug("message sent to error topic",
			slog.String("error_topic", targetTopic),
			slog.Int("retry_count", retryCount),
			slog.Time("next_attempt", nextAttemptTime))
	case <-time.After(3 * time.Second):
		err := fmt.Errorf("error topic delivery timeout after 3s")
		span.RecordError(err)
		span.SetStatus(codes.Error, "delivery timeout")
		return err
	case <-ctx.Done():
		span.RecordError(ctx.Err())
		span.SetStatus(codes.Error, "context cancelled")
		return ctx.Err()
	}

	return nil
}

// append information to retry msg headers
func (c *KafkaConsumer) buildRetryHeaders(msg *kafka.Message, retryCount int, processingErr error, scheduledTime time.Time) []kafka.Header {
	headers := make([]kafka.Header, 0, len(msg.Headers)+6)

	originalTopic := c.getOriginalTopic(msg.Headers)
	if originalTopic == "" {
		originalTopic = *msg.TopicPartition.Topic
	}

	for _, h := range msg.Headers {
		if h.Key != XRetryCountHeader &&
			h.Key != XExceptionMessageHeader &&
			h.Key != XExceptionTypeHeader &&
			h.Key != XFailedTimestampHeader &&
			h.Key != XOriginalTopicHeader {
			headers = append(headers, h)
		}
	}

	headers = append(headers,
		kafka.Header{Key: XOriginalTopicHeader, Value: []byte(originalTopic)},
		kafka.Header{Key: XRetryCountHeader, Value: []byte(strconv.Itoa(retryCount))},
		kafka.Header{Key: XScheduledTimeHeader, Value: []byte(scheduledTime.Format(time.RFC3339))},
		kafka.Header{Key: XExceptionMessageHeader, Value: []byte(processingErr.Error())},
		kafka.Header{Key: XExceptionTypeHeader, Value: []byte(fmt.Sprintf("%T", processingErr))},
		kafka.Header{Key: XFailedTimestampHeader, Value: []byte(time.Now().Format(time.RFC3339))},
	)

	return headers
}

// return current retry count from kafka msg header (x-retry-count)
func (c *KafkaConsumer) getCurrentRetryCount(headers []kafka.Header) int {
	for _, h := range headers {
		if h.Key == XRetryCountHeader {
			count, _ := strconv.Atoi(string(h.Value))
			return count
		}
	}
	return 0
}

func (c *KafkaConsumer) getOriginalTopic(headers []kafka.Header) string {
	for _, h := range headers {
		if h.Key == XOriginalTopicHeader {
			return string(h.Value)
		}
	}
	return ""
}

func (c *KafkaConsumer) getScheduledTime(headers []kafka.Header) time.Time {
	for _, h := range headers {
		if h.Key == XScheduledTimeHeader {
			t, _ := time.Parse(time.RFC3339, string(h.Value))
			return t
		}
	}
	return time.Time{}
}

func (c *KafkaConsumer) extractTraceContext(ctx context.Context, headers []kafka.Header) context.Context {
	carrier := propagation.MapCarrier{}
	for _, header := range headers {
		carrier.Set(header.Key, string(header.Value))
	}

	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
