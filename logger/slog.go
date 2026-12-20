package logger

import (
	"fmt"
	"log/slog"
)

// SlogLogger adapts an application-owned slog.Logger to Logger.
type SlogLogger struct {
	Logger *slog.Logger
}

func (l SlogLogger) Errorf(format string, args ...interface{}) {
	l.Logger.Error(fmt.Sprintf(format, args...))
}

func (l SlogLogger) Warningf(format string, args ...interface{}) {
	l.Logger.Warn(fmt.Sprintf(format, args...))
}

func (l SlogLogger) Infof(format string, args ...interface{}) {
	l.Logger.Info(fmt.Sprintf(format, args...))
}

func (l SlogLogger) Debugf(format string, args ...interface{}) {
	l.Logger.Debug(fmt.Sprintf(format, args...))
}
