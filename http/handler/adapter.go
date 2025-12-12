package handler

import "net/http"

type AdapterOptions struct {
	Decoder       Decoder
	Encoder       Encoder
	ErrorWriter   ErrorWriter
	SuccessStatus int
}

func Adapt[Req any, Res any](
	h Handler[Req, Res],
	opts AdapterOptions,
) http.HandlerFunc {

	return func(w http.ResponseWriter, r *http.Request) {

		var req Req

		decoder := opts.Decoder
		if decoder == nil {
			decoder = defaultDecoder
		}

		if decoder != nil {
			if err := decoder(r.Context(), r, &req); err != nil {
				opts.ErrorWriter(w, r, err)
				return
			}
		}

		res, err := h.Handle(r.Context(), &req)
		if err != nil {
			opts.ErrorWriter(w, r, err)
			return
		}

		status := opts.SuccessStatus
		if status == 0 {
			status = http.StatusOK
		}

		encoder := opts.Encoder
		if encoder == nil {
			encoder = defaultEncoder
		}

		encoder(w, r, status, res)
	}
}
