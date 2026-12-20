// Package logger defines the logging contract used by the database.
package logger

// Logger receives database and Badger diagnostics. Implementations must be safe
// for concurrent use. The interface is compatible with badger.Logger.
type Logger interface {
	Errorf(format string, args ...interface{})
	Warningf(format string, args ...interface{})
	Infof(format string, args ...interface{})
	Debugf(format string, args ...interface{})
}

// NopLogger discards all log messages.
type NopLogger struct{}

func (NopLogger) Errorf(string, ...interface{})   {}
func (NopLogger) Warningf(string, ...interface{}) {}
func (NopLogger) Infof(string, ...interface{})    {}
func (NopLogger) Debugf(string, ...interface{})   {}
