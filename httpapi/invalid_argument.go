package httpapi

import (
	"errors"
	"fmt"

	"github.com/iotopo/etsdb"
)

type invalidArgumentError struct{ error }

func (e invalidArgumentError) Is(target error) bool { return target == etsdb.ErrInvalidArgument }
func (e invalidArgumentError) Unwrap() error        { return e.error }
func invalidArgument(err error) error {
	if err == nil || errors.Is(err, etsdb.ErrInvalidArgument) {
		return err
	}
	return invalidArgumentError{err}
}
func invalidArgumentf(format string, args ...any) error {
	return invalidArgument(fmt.Errorf(format, args...))
}
