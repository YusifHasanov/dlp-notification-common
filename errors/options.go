package errors

// Option functional option pattern
type Option func(*AppError)

// WithCause sets underlying cause error
func WithCause(err error) Option {
	return func(a *AppError) {
		a.Cause = err
	}
}

// Retryable marks error as retryable (for MQ, HTTP retry, etc.)
func Retryable() Option {
	return func(a *AppError) {
		a.Retryable = true
	}
}
