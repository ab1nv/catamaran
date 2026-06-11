package raft

import (
	"log/slog"
	"os"
)

var logger *slog.Logger

func init() {
	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	logger = slog.New(handler)
}

func SetLogger(l *slog.Logger) {
	logger = l
}

func logInfo(msg string, args ...any) {
	logger.Info(msg, args...)
}

func logDebug(msg string, args ...any) {
	logger.Debug(msg, args...)
}

func logWarn(msg string, args ...any) {
	logger.Warn(msg, args...)
}

func logError(msg string, args ...any) {
	logger.Error(msg, args...)
}
