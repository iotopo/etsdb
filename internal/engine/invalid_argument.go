package engine

import (
	"errors"
	"fmt"
)

// ErrInvalidArgument identifies invalid caller input. Storage and lifecycle
// failures do not wrap this error. Existing descriptive error text is preserved.
var ErrInvalidArgument = errors.New("invalid argument")

// ErrQueryLimitExceeded identifies a query that exceeded a configured memory bound.
var ErrQueryLimitExceeded = errors.New("query resource limit exceeded")

type queryLimitError struct{ error }

func (e queryLimitError) Is(target error) bool { return target == ErrQueryLimitExceeded }
func (e queryLimitError) Unwrap() error        { return e.error }

func queryLimitExceededf(format string, args ...any) error {
	return queryLimitError{fmt.Errorf(format, args...)}
}

type invalidArgumentError struct{ error }

func (e invalidArgumentError) Is(target error) bool { return target == ErrInvalidArgument }
func (e invalidArgumentError) Unwrap() error        { return e.error }

func invalidArgument(err error) error {
	if err == nil || errors.Is(err, ErrInvalidArgument) {
		return err
	}
	return invalidArgumentError{err}
}

func invalidArgumentf(format string, args ...any) error {
	return invalidArgument(fmt.Errorf(format, args...))
}
