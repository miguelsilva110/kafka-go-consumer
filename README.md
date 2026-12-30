# kafka-go-consumer

Kafka consumer framework for Go (confluent-kafka-go) with retry topics, dead letter topics, per-partition concurrency and OpenTelemetry tracing and metrics.

```sh
go get github.com/miguelsilva110/kafka-go-consumer
```

## Overview

Kafka consumer framework with automatic retry logic, tracing support, and DLQ handling. The implementation follows Spring Kafka's retry pattern and integrates OpenTelemetry for end-to-end observability.
## Key Features

### 1. **Automatic Retry Mechanism**
- Configurable retry attempts (default: 5)
- Configurable delays between retries (default: 30 seconds)
- Messages are sent to a retry topic on failure with preserved trace context
- Partition pause/resume mechanism ensures messages wait for their scheduled retry time

### 2. **Dead Letter Queue**
- Messages that exceed maximum retry attempts are sent to a dead letter topic
- Comprehensive error metadata stored in message headers
- Preserves original message content and trace context for debugging

## Architecture

### Message Flow

1. **Main Consumer** polls from the main topic
2. On **processing failure**, a retryable error sends the message to the retry topic with:
    - Retry count header
    - Scheduled time header set to now + retry_delay
    - Original trace context preserved
   A non-retryable error (an error implementing `IsRetryable() bool` that returns `false`, such as `domain.DecodeError`) skips the retry topic and goes directly to the dead letter topic.
3. **Retry Consumer** reads from retry topic and:
    - Checks scheduled time header
    - If scheduled for future: pauses partition, waits, then resumes
    - If ready: processes message
4. On **retry failure**:
    - If `retry_count < max_retries`: loops back to retry topic with incremented count
    - If `retry_count >= max_retries`: sends to dead letter topic
5. On **critical failure**:
    - default backoff of 30s
    - then keeps retrying the same message


### Configuration
```yaml
consumers:
  - name: "orders"
    topic: "orders-qa"
    group_id: "order-service"
    poll_interval: "100ms"      # Go duration, needs a unit
    poll_retry_interval: "750ms"
    max_retries: 5
    retry_delay: "30s"
    concurrency: 3              # optional, default 1
```

`concurrency` starts that many workers for the topic's main consumer. All workers share the `group_id`, so Kafka gives each partition to exactly one worker and per-partition ordering is kept. Notes:

- Useful concurrency is capped by the topic's partition count. Extra workers stay idle.
- The retry consumer always runs a single worker.
- `concurrency` unset or `0` means 1. A negative value is rejected when the manager is created.
- The manager creates one producer per security protocol for the retry and dead letter topics and shares it between all workers and retry consumers (`kafka.Producer` is safe for concurrent use). It closes the producers when `StartConsumers` returns. When you create consumers yourself, pass `consumer.WithProducer(p)` to share one; without it each consumer opens its own and closes it in `Close()`.
- The same handler instance is called by all workers at once, so handlers must be goroutine-safe.
- Logs, spans and metrics carry a `consumer_index` attribute (0 to N-1) to tell workers apart.

### Message Headers

The following headers are added/updated throughout the retry process:

| Header | Description                                           |
|--------|-------------------------------------------------------|
| `traceparent` | OpenTelemetry trace context (preserved from original) |
| `x-retry-count` | Current retry attempt number                          |
| `x-original-topic` | Topic where message was first consumed                |
| `x-scheduled-time` | Next Scheduled timestamp                              |
| `x-exception-message` | Error message from failed processing                  |
| `x-exception-type` | Exception type                                        |
| `x-failed-timestamp` | Timestamp when processing failed                      |

## Implementation Details

### Partition Pause/Resume Pattern

When a message is not yet ready for processing (custom scheduled header in the future):

1. Consumer pauses the partition
2. Launches a goroutine with a timer
3. When timer fires, seeks back to the same offset and resumes partition
4. Message is re-read and processed

This ensures messages wait at their current offset without blocking the consumer or requiring external scheduling.

## Observability

### Logs
```
level=INFO msg="message sent to error topic" error_topic=orders-retry retry_count=1 next_attempt=2024-12-04T17:03:36Z
level=INFO msg="message not ready, pausing partition" wait=29.4s scheduled_time=2024-12-04T17:03:36Z
level=INFO msg="partition resumed and seeked" partition=0 offset=843
level=WARN msg="max retries reached, sending to DL" retry_count=5 max_retries=5
```

### Traces

Each message creates a trace with spans for:
- Initial consumption (`kafka.process_message`)
- Retry production (`kafka.send_to_error_topic`)
- Each retry attempt (`kafka.process_message`)
- Final DLQ production (if applicable)

### Tests

To run use:  ```go test -tags=integration -v ./...```
