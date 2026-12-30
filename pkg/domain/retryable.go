package domain

import "errors"

type RetryableError interface {
	IsRetryable() bool
}

func IsRetryable(err error) bool {
	var retryable RetryableError
	if errors.As(err, &retryable) {
		return retryable.IsRetryable()
	}
	return true
}
