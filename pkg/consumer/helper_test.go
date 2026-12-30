package consumer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	removeConfig "github.com/miguelsilva110/kafka-go-consumer/pkg/config"
)

func TestGetAutoOffsetResetOrDefault_ConfiguredValue(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		AutoOffsetReset: "latest",
	}

	result := GetAutoOffsetResetOrDefault(config)

	assert.Equal(t, "latest", result)
}

func TestGetAutoOffsetResetOrDefault_NotSet(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{}

	result := GetAutoOffsetResetOrDefault(config)

	assert.Equal(t, DefaultAutoOffsetReset, result)
}

func TestGetMessageConsumptionTimeoutOrDefault_ConfiguredValue(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MessageConsumptionTimeout: "5s",
	}

	result, err := GetMessageConsumptionTimeoutOrDefault(config)

	assert.NoError(t, err)
	assert.Equal(t, 5*time.Second, result)
}

func TestGetMessageConsumptionTimeoutOrDefault_NotSet(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{}

	result, err := GetMessageConsumptionTimeoutOrDefault(config)

	assert.NoError(t, err)
	assert.Equal(t, DefaultMessageConsumptionTimeout, result.String())
}

func TestGetMessageConsumptionTimeoutOrDefault_InvalidFormat(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MessageConsumptionTimeout: "invalid",
	}

	result, err := GetMessageConsumptionTimeoutOrDefault(config)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error parsing messageConsumptionTimeout")
	assert.Equal(t, time.Duration(0), result)
}

func TestGetPollIntervalOrDefault_MainConsumer_ConfiguredValue(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		PollInterval: "500ms",
	}

	result, err := GetPollIntervalOrDefault(config, false)

	assert.NoError(t, err)
	assert.Equal(t, 500*time.Millisecond, result)
}

func TestGetPollIntervalOrDefault_MainConsumer_NotSet(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{}

	result, err := GetPollIntervalOrDefault(config, false)

	assert.NoError(t, err)
	assert.Equal(t, DefaultPollInterval, result)
}

func TestGetPollIntervalOrDefault_MainConsumer_InvalidFormat(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		PollInterval: "invalid",
	}

	result, err := GetPollIntervalOrDefault(config, false)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error parsing poll interval")
	assert.Equal(t, time.Duration(0), result)
}

func TestGetPollIntervalOrDefault_RetryConsumer_ConfiguredValue(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		PollRetryInterval: "2s",
	}

	result, err := GetPollIntervalOrDefault(config, true)

	assert.NoError(t, err)
	assert.Equal(t, 2*time.Second, result)
}

func TestGetPollIntervalOrDefault_RetryConsumer_NotSet(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{}

	result, err := GetPollIntervalOrDefault(config, true)

	assert.NoError(t, err)
	assert.Equal(t, DefaultPollRetryInterval, result)
}

func TestGetPollIntervalOrDefault_RetryConsumer_InvalidFormat(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		PollRetryInterval: "invalid",
	}

	result, err := GetPollIntervalOrDefault(config, true)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error parsing poll interval")
	assert.Equal(t, time.Duration(0), result)
}

func TestGetMaxRetriesAndRetryDelayOrDefault_RetryConsumer_ConfiguredValues(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MaxRetries: 3,
		RetryDelay: "45s",
	}

	retries, delay, err := GetMaxRetriesAndRetryDelayOrDefault(config, true)

	assert.NoError(t, err)
	assert.Equal(t, 3, retries)
	assert.Equal(t, 45*time.Second, delay)
}

func TestGetMaxRetriesAndRetryDelayOrDefault_RetryConsumer_DefaultMaxRetries(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MaxRetries: 0,
		RetryDelay: "30s",
	}

	retries, delay, err := GetMaxRetriesAndRetryDelayOrDefault(config, true)

	assert.NoError(t, err)
	assert.Equal(t, DefaultMaxRetries, retries)
	assert.Equal(t, 30*time.Second, delay)
}

func TestGetMaxRetriesAndRetryDelayOrDefault_RetryConsumer_DefaultRetryDelay(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MaxRetries: 5,
		RetryDelay: "",
	}

	retries, delay, err := GetMaxRetriesAndRetryDelayOrDefault(config, true)

	assert.NoError(t, err)
	assert.Equal(t, 5, retries)
	assert.Equal(t, DefaultRetryDelay, delay)
}

func TestGetMaxRetriesAndRetryDelayOrDefault_RetryConsumer_BothDefaults(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MaxRetries: 0,
		RetryDelay: "",
	}

	retries, delay, err := GetMaxRetriesAndRetryDelayOrDefault(config, true)

	assert.NoError(t, err)
	assert.Equal(t, DefaultMaxRetries, retries)
	assert.Equal(t, DefaultRetryDelay, delay)
}

func TestGetMaxRetriesAndRetryDelayOrDefault_RetryConsumer_InvalidDelayFormat(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MaxRetries: 3,
		RetryDelay: "invalid",
	}

	retries, delay, err := GetMaxRetriesAndRetryDelayOrDefault(config, true)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error parsing max retry delay")
	assert.Equal(t, 3, retries)
	assert.Equal(t, time.Duration(0), delay)
}

func TestGetMaxRetriesAndRetryDelayOrDefault_MainConsumer_ReturnsZeroDelay(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		MaxRetries: 5,
		RetryDelay: "30s",
	}

	retries, delay, err := GetMaxRetriesAndRetryDelayOrDefault(config, false)

	assert.NoError(t, err)
	assert.Equal(t, 5, retries)
	assert.Equal(t, time.Duration(0), delay)
}

func TestGetTopicNameAndErrorTopicName_MainConsumer(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		Topic: "orders",
	}

	topic, errorTopic := GetTopicNameAndErrorTopicName(config, "order-service", false)

	assert.Equal(t, "orders", topic)
	assert.Equal(t, "orders-order-service-retry", errorTopic)
}

func TestGetTopicNameAndErrorTopicName_RetryConsumer(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		Topic: "orders",
	}

	topic, errorTopic := GetTopicNameAndErrorTopicName(config, "order-service", true)

	assert.Equal(t, "orders-order-service-retry", topic)
	assert.Equal(t, "orders-order-service-retry-deadletter", errorTopic)
}

func TestGetConcurrencyOrDefault_NotSet(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{}

	result, err := GetConcurrencyOrDefault(config)

	assert.NoError(t, err)
	assert.Equal(t, DefaultConcurrency, result)
}

func TestGetConcurrencyOrDefault_ConfiguredValue(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		Concurrency: 3,
	}

	result, err := GetConcurrencyOrDefault(config)

	assert.NoError(t, err)
	assert.Equal(t, 3, result)
}

func TestGetConcurrencyOrDefault_Negative(t *testing.T) {
	config := &removeConfig.KafkaConsumerConfig{
		Concurrency: -1,
	}

	result, err := GetConcurrencyOrDefault(config)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "concurrency must be >= 0")
	assert.Equal(t, 0, result)
}
