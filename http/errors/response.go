package httperrors

import "github.com/YusifHasanov/dlp-notification-common/errors"

type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func FromAppError(err *errors.AppError) ErrorResponse {
	return ErrorResponse{
		Error: ErrorBody{
			Code:    string(err.Code),
			Message: err.Message,
		},
	}
}
