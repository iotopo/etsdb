//go:build !windows

package managedprobe

import "time"

var clockOrigin = time.Now()

func preciseNow() int64 { return time.Since(clockOrigin).Nanoseconds() }
