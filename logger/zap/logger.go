package zaplogger

import (
	"context"
	"os"

	"github.com/YusifHasanov/dlp-notification-common/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type Logger struct {
	z *zap.Logger
}

func New(json bool) *Logger {
	cfg := zapcore.EncoderConfig{
		TimeKey:      "ts",
		LevelKey:     "level",
		MessageKey:   "msg",
		CallerKey:    "caller",
		EncodeTime:   zapcore.ISO8601TimeEncoder,
		EncodeLevel:  zapcore.CapitalLevelEncoder,
		EncodeCaller: zapcore.ShortCallerEncoder,
	}

	var enc zapcore.Encoder
	if json {
		enc = zapcore.NewJSONEncoder(cfg)
	} else {
		enc = zapcore.NewConsoleEncoder(cfg)
	}

	core := zapcore.NewCore(enc, zapcore.AddSync(os.Stdout), zap.DebugLevel)

	z := zap.New(
		core,
		zap.AddCaller(),
		zap.AddCallerSkip(2),
	)

	return &Logger{z: z}
}

/* ---------- interface implementation ---------- */

func (l *Logger) Debug(ctx context.Context, msg string, fields ...logger.Fields) {
	l.z.Debug(msg, toZapFields(ctx, fields...)...)
}

func (l *Logger) Info(ctx context.Context, msg string, fields ...logger.Fields) {
	l.z.Info(msg, toZapFields(ctx, fields...)...)
}

func (l *Logger) Warn(ctx context.Context, msg string, fields ...logger.Fields) {
	l.z.Warn(msg, toZapFields(ctx, fields...)...)
}

func (l *Logger) Error(ctx context.Context, msg string, fields ...logger.Fields) {
	l.z.Error(msg, toZapFields(ctx, fields...)...)
}

func (l *Logger) Fatal(ctx context.Context, msg string, fields ...logger.Fields) {
	l.z.Fatal(msg, toZapFields(ctx, fields...)...)
}

/* ---------- helpers ---------- */

func toZapFields(ctx context.Context, fields ...logger.Fields) []zap.Field {
	zfs := make([]zap.Field, 0)

	for _, f := range fields {
		for k, v := range f {
			zfs = append(zfs, zap.Any(k, v))
		}
	}

	if ctx != nil {
		if reqID, ok := ctx.Value("request_id").(string); ok {
			zfs = append(zfs, zap.String("request_id", reqID))
		}
	}

	return zfs
}
