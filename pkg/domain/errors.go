package domain

import "fmt"

type DecodeError struct {
	Err error
}

func NewDecodeError(msg string, err error) *DecodeError {
	return &DecodeError{Err: fmt.Errorf("%s: %w", msg, err)}
}

func (e *DecodeError) Error() string { return e.Err.Error() }
func (e *DecodeError) Unwrap() error { return e.Err }

// IsRetryable since is a decode error, should go directly to DL
func (e *DecodeError) IsRetryable() bool { return false }
