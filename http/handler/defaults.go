package handler

var (
	defaultDecoder Decoder = DecoderChain{
		JSONBodyDecoder,
		QueryDecoder,
	}.Decode

	defaultEncoder Encoder = JSONWriter

	defaultErrorWriter ErrorWriter
)

func SetDefaultDecoder(d Decoder) {
	defaultDecoder = d
}

func SetDefaultErrorWriter(w ErrorWriter) {
	defaultErrorWriter = w
}
