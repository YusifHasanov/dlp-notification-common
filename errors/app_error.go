package errors

import "fmt"

type Code string

const (
	CodeBadRequest Code = "BAD_REQUEST"
	CodeNotFound   Code = "NOT_FOUND"
	CodeInternal   Code = "INTERNAL_ERROR"
)

type AppError struct {
	Code      Code
	Message   string
	Status    int
	Retryable bool
	Cause     error
}

func (e *AppError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

// Go-idiomatic error wrapping
func (e *AppError) Unwrap() error {
	return e.Cause
}

func New(
	code Code,
	status int,
	msg string,
	opts ...Option,
) *AppError {

	err := &AppError{
		Code:    code,
		Status:  status,
		Message: msg,
	}

	for _, opt := range opts {
		opt(err)
	}

	return err
}

func BadRequest(msg string) *AppError {
	return New(CodeBadRequest, 400, msg)
}

func NotFound(msg string) *AppError {
	return New(CodeNotFound, 404, msg)
}

func Internal(msg string, err error) *AppError {
	return New(
		CodeInternal,
		500,
		msg,
		WithCause(err),
		Retryable(),
	)
}
