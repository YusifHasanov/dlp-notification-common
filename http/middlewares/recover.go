package middlewares

import (
	"net/http"

	"github.com/YusifHasanov/dlp-notification-common/logger"
)

func Recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		defer func() {
			if rec := recover(); rec != nil {

				logger.ErrorCtx(
					r.Context(),
					"PANIC recovered",
					logger.Fields{
						"panic": rec,
						"path":  r.URL.Path,
					},
				)

			}
		}()

		next.ServeHTTP(w, r)
	})
}
