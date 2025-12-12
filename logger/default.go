package logger

import (
	"context"
	"sync"
)

var (
	defaultLogger Logger
	mu            sync.RWMutex
)

func SetDefault(l Logger) {
	mu.Lock()
	defer mu.Unlock()
	defaultLogger = l
}

func L() Logger {
	mu.RLock()
	defer mu.RUnlock()

	if defaultLogger == nil {
		panic("logger: default logger is not set")
	}
	return defaultLogger
}

/* ---------- helpers (no ctx) ---------- */

func Debug(msg string, fields ...Fields) {
	L().Debug(context.Background(), msg, fields...)
}

func Info(msg string, fields ...Fields) {
	L().Info(context.Background(), msg, fields...)
}

func Warn(msg string, fields ...Fields) {
	L().Warn(context.Background(), msg, fields...)
}

func Error(msg string, fields ...Fields) {
	L().Error(context.Background(), msg, fields...)
}

func Fatal(msg string, fields ...Fields) {
	L().Fatal(context.Background(), msg, fields...)
}

/* ---------- helpers (with ctx) ---------- */

func DebugCtx(ctx context.Context, msg string, fields ...Fields) {
	L().Debug(ctx, msg, fields...)
}

func InfoCtx(ctx context.Context, msg string, fields ...Fields) {
	L().Info(ctx, msg, fields...)
}

func ErrorCtx(ctx context.Context, msg string, fields ...Fields) {
	L().Error(ctx, msg, fields...)
}
