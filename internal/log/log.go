package log

import (
	"log/slog"
	"os"
	"time"
)

var logger *slog.Logger

func New(file string) (err error) {
	ioWriter := os.Stdout
	if file != "" && file != "stdout" {
		logFile, e := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
		if e != nil {
			err = e
		} else {
			ioWriter = logFile
		}
	}
	replaceAttr := func(groups []string, attr slog.Attr) slog.Attr {
		if attr.Key == slog.TimeKey && len(groups) == 0 {
			return slog.String(slog.TimeKey, attr.Value.Time().Format(time.RFC3339))
		}
		return attr
	}
	opts := &slog.HandlerOptions{ReplaceAttr: replaceAttr}
	handler := slog.NewJSONHandler(ioWriter, opts)
	logger = slog.New(handler)
	return
}

func Info(msg string, args ...any) {
	logger.Info(msg, args...)
}

func Warn(msg string, args ...any) {
	logger.Warn(msg, args...)
}

func Error(msg string, args ...any) {
	logger.Error(msg, args...)
}
