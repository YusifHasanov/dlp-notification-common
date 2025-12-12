package handler

import (
	"encoding/json"
	"net/http"

	"github.com/YusifHasanov/dlp-notification-common/errors"
	httperrors "github.com/YusifHasanov/dlp-notification-common/http/errors"
	goErrors "github.com/pkg/errors"
)

func JSONDecoder(r *http.Request, v any) error {
	return json.NewDecoder(r.Body).Decode(v)
}

func JSONWriter(w http.ResponseWriter, _ *http.Request, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func WriteHTTPError(w http.ResponseWriter, r *http.Request, err error) {

	var appErr *errors.AppError
	if goErrors.As(err, &appErr) {
		JSONWriter(w, r, appErr.Status, httperrors.FromAppError(appErr))
		return
	}

	internal := errors.Internal("Internal server error", err)
	JSONWriter(w, r, 500, httperrors.FromAppError(internal))
}
