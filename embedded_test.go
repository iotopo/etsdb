package etsdb_test

import (
	"fmt"
	"strings"
	"sync"
)

type captureLogger struct {
	mu       sync.Mutex
	messages []string
}

func (l *captureLogger) record(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, fmt.Sprintf(format, args...))
}

func (l *captureLogger) Errorf(f string, a ...interface{})   { l.record(f, a...) }
func (l *captureLogger) Warningf(f string, a ...interface{}) { l.record(f, a...) }
func (l *captureLogger) Infof(f string, a ...interface{})    { l.record(f, a...) }
func (l *captureLogger) Debugf(f string, a ...interface{})   { l.record(f, a...) }

func (l *captureLogger) contains(fragment string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, message := range l.messages {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}
