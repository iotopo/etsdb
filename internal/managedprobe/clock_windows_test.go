//go:build windows

package managedprobe

import (
	"syscall"
	"unsafe"
)

var performanceCounter = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")
var performanceFrequency = func() int64 {
	var frequency int64
	proc := syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency")
	ok, _, err := proc.Call(uintptr(unsafe.Pointer(&frequency)))
	if ok == 0 || frequency <= 0 {
		panic(err)
	}
	return frequency
}()

// QPC avoids coarse time.Now samples observed on the validation host.
func preciseNow() int64 {
	var ticks int64
	ok, _, err := performanceCounter.Call(uintptr(unsafe.Pointer(&ticks)))
	if ok == 0 {
		panic(err)
	}
	return (ticks/performanceFrequency)*1e9 + (ticks%performanceFrequency)*1e9/performanceFrequency
}
