package handler

import (
	"context"
	"net/http"
)

type Decoder func(ctx context.Context, r *http.Request, v any) error
type Encoder func(w http.ResponseWriter, r *http.Request, status int, body any)
type ErrorWriter func(w http.ResponseWriter, r *http.Request, err error)
