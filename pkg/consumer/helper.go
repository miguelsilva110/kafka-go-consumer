package consumer

import (
	"fmt"
	"time"

	"github.com/miguelsilva110/kafka-go-consumer/pkg/config"
)

func GetAutoOffsetResetOrDefault(consumerCfg *config.KafkaConsumerConfig) string {
	autoOffsetReset := DefaultAutoOffsetReset
	if consumerCfg.AutoOffsetReset != "" {
		autoOffsetReset = consumerCfg.AutoOffsetReset
	}
	return autoOffsetReset
}

func GetSecurityProtocolOrDefault(consumerCfg *config.KafkaConsumerConfig) string {
	securityProtocol := DefaultSecurityProtocolKafkaValue
	if consumerCfg.SecurityProtocol != "" {
		securityProtocol = consumerCfg.SecurityProtocol
	}
	return securityProtocol
}

func GetMessageConsumptionTimeoutOrDefault(consumerCfg *config.KafkaConsumerConfig) (time.Duration, error) {
	messageConsumptionTimeout := DefaultMessageConsumptionTimeout
	if consumerCfg.MessageConsumptionTimeout != "" {
		messageConsumptionTimeout = consumerCfg.MessageConsumptionTimeout
	}

	duration, err := time.ParseDuration(messageConsumptionTimeout)
	if err != nil {
		return 0, fmt.Errorf("error parsing messageConsumptionTimeout: %v", err)
	}
	return duration, nil
}

func GetPollIntervalOrDefault(consumerCfg *config.KafkaConsumerConfig, isRetryConsumer bool) (time.Duration, error) {
	// int value default is 0, no custom added so we should use the default values
	if isRetryConsumer {
		if consumerCfg.PollRetryInterval == "" {
			return DefaultPollRetryInterval, nil // 1000ms default for retry consumer
		}
		// retry topic poll interval defined in ms
		duration, err := time.ParseDuration(consumerCfg.PollRetryInterval)
		if err != nil {
			return 0, fmt.Errorf("error parsing poll interval: %v", err)
		}
		return duration, nil
	}

	if consumerCfg.PollInterval == "" {
		return DefaultPollInterval, nil // default 200ms for main topic
	}

	// main topic poll interval defined in ms
	duration, err := time.ParseDuration(consumerCfg.PollInterval)
	if err != nil {
		return 0, fmt.Errorf("error parsing poll interval: %v", err)
	}
	return duration, nil
}

func GetMaxRetriesAndRetryDelayOrDefault(consumerCfg *config.KafkaConsumerConfig, isRetryConsumer bool) (int, time.Duration, error) {
	maxRetries := consumerCfg.MaxRetries
	retryDelay := consumerCfg.RetryDelay

	if isRetryConsumer {
		if maxRetries == 0 {
			maxRetries = DefaultMaxRetries // default 5 retried for retry topic
		}

		if retryDelay == "" {
			return maxRetries, DefaultRetryDelay, nil // default 30s retry delay
		}

		delay, err := time.ParseDuration(retryDelay)
		if err != nil {
			return maxRetries, 0, fmt.Errorf("error parsing max retry delay: %v", err)
		}

		return maxRetries, delay, nil
	}

	return maxRetries, 0, nil
}

func GetConcurrencyOrDefault(consumerCfg *config.KafkaConsumerConfig) (int, error) {
	if consumerCfg.Concurrency < 0 {
		return 0, fmt.Errorf("concurrency must be >= 0, got %d", consumerCfg.Concurrency)
	}
	if consumerCfg.Concurrency == 0 {
		return DefaultConcurrency, nil
	}
	return consumerCfg.Concurrency, nil
}

func GetRetryTopicName(consumerCfg *config.KafkaConsumerConfig, serviceName string) string {
	return fmt.Sprintf("%s-%s-retry", consumerCfg.Topic, serviceName)
}

func GetDeadLetterTopicName(consumerCfg *config.KafkaConsumerConfig, serviceName string) string {
	return fmt.Sprintf("%s-deadletter", GetRetryTopicName(consumerCfg, serviceName))
}

func GetTopicNameAndErrorTopicName(consumerCfg *config.KafkaConsumerConfig, serviceName string, isRetryConsumer bool) (string, string) {
	retryTopicName := GetRetryTopicName(consumerCfg, serviceName)

	if isRetryConsumer {
		// onErrorTopic for retry topic is DL topic
		return retryTopicName, GetDeadLetterTopicName(consumerCfg, serviceName)
	}
	// onErrorTopic for main topic is retry topic
	return consumerCfg.Topic, retryTopicName
}
