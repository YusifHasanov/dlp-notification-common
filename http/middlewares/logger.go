package middlewares

import (
	"net/http"
	"time"

	"github.com/YusifHasanov/dlp-notification-common/logger"
	"github.com/go-chi/chi/v5/middleware"
)

func Logger() func(http.Handler) http.Handler {

	return func(next http.Handler) http.Handler {

		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r)

			logRequest(
				r,
				ww.Status(),
				time.Since(start).Milliseconds(),
				ww.BytesWritten(),
			)
		})
	}
}

func logRequest(
	r *http.Request,
	status int,
	durationMs int64,
	size int,
) {
	ctx := r.Context()

	fields := logger.Fields{
		"method":       r.Method,
		"path":         r.URL.Path,
		"status":       status,
		"duration_ms":  durationMs,
		"responseSize": size,
		"remote_ip":    r.RemoteAddr,
	}

	if status < 400 {
		logger.L().Info(ctx, "HTTP request", fields)
	} else {
		logger.L().Error(ctx, "HTTP request failed", fields)
	}
}
