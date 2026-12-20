//go:build windows

package engine

import (
	"syscall"
	"unsafe"
)

var storeProbeCounter = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")
var storeProbeFrequency = func() int64 {
	var frequency int64
	proc := syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency")
	ok, _, err := proc.Call(uintptr(unsafe.Pointer(&frequency)))
	if ok == 0 || frequency <= 0 {
		panic(err)
	}
	return frequency
}()

// QPC avoids coarse time.Now samples observed on the validation host.
func storeProbeNow() int64 {
	var ticks int64
	ok, _, err := storeProbeCounter.Call(uintptr(unsafe.Pointer(&ticks)))
	if ok == 0 {
		panic(err)
	}
	return (ticks/storeProbeFrequency)*1e9 + (ticks%storeProbeFrequency)*1e9/storeProbeFrequency
}
