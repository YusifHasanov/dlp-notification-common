package handler

import (
	"context"
	"encoding/json"
	"net/http"
)

type DecoderChain []Decoder

func (c DecoderChain) Decode(
	ctx context.Context,
	r *http.Request,
	v any,
) error {
	for _, d := range c {
		if err := d(ctx, r, v); err != nil {
			return err
		}
	}
	return nil
}

// ---- built-in decoders ----

func JSONBodyDecoder(_ context.Context, r *http.Request, v any) error {
	if r.Body == nil {
		return nil
	}
	return json.NewDecoder(r.Body).Decode(v)
}

func QueryDecoder(_ context.Context, r *http.Request, v any) error {
	q := r.URL.Query()
	if len(q) == 0 {
		return nil
	}
	b, _ := json.Marshal(q)
	return json.Unmarshal(b, v)
}

func HeaderDecoder(_ context.Context, r *http.Request, v any) error {
	headers := map[string]string{}
	for k := range r.Header {
		headers[k] = r.Header.Get(k)
	}
	b, _ := json.Marshal(headers)
	return json.Unmarshal(b, v)
}
