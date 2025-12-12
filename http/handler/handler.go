package handler

import (
	"context"
	"net/http"
)

type Handler[Req any, Res any] interface {
	Handle(ctx context.Context, req *Req) (*Res, error)
}

type HandlerFunc[Req any, Res any] func(ctx context.Context, req *Req) (*Res, error)

func (f HandlerFunc[Req, Res]) Handle(ctx context.Context, req *Req) (*Res, error) {
	return f(ctx, req)
}

func Handle[Req any, Res any](h Handler[Req, Res]) http.HandlerFunc {

	if defaultErrorWriter == nil {
		panic("handler: default error writer is not set")
	}

	return Adapt(h, AdapterOptions{
		Decoder:     defaultDecoder,
		Encoder:     defaultEncoder,
		ErrorWriter: defaultErrorWriter,
	})
}

func HandleWith[Req any, Res any](
	h Handler[Req, Res],
	opts AdapterOptions,
) http.HandlerFunc {

	if opts.ErrorWriter == nil {
		opts.ErrorWriter = defaultErrorWriter
	}

	return Adapt(h, opts)
}
