package errors

type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

type ErrorBody struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func BuildError(appErr *AppError) ErrorResponse {
	return ErrorResponse{
		Error: ErrorBody{
			Code:    appErr.Status,
			Message: appErr.Message,
		},
	}
}
