package config

type KafkaConfig struct {
	BootstrapServers  string `mapstructure:"bootstrap_servers"`
	SchemaRegistryUrl string `mapstructure:"schema_registry_url"`
	Consumer          *[]KafkaConsumerConfig
}

type KafkaConsumerConfig struct {
	Name                      string
	Topic                     string
	GroupID                   string `mapstructure:"group_id"`
	AutoOffsetReset           string `mapstructure:"auto_offset_reset"`
	SecurityProtocol          string `mapstructure:"security_protocol"`
	PollInterval              string `mapstructure:"poll_interval"`
	PollRetryInterval         string `mapstructure:"poll_retry_interval"`
	RetryDelay                string `mapstructure:"retry_delay"`
	MaxRetries                int    `mapstructure:"max_retries"`
	MessageConsumptionTimeout string `mapstructure:"message_consumption_timeout"`
	Concurrency               int    `mapstructure:"concurrency"`
}
