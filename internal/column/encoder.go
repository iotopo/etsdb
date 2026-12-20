package column

import "unsafe"

const defaultRetainedBytes = 1 << 20

// Encoder reuses private working buffers. Its zero value is ready to use.
// An Encoder belongs to one caller and must not be used concurrently. Returned
// blocks own their bytes and remain valid across later Encode calls.
type Encoder struct {
	// MaxRetainedBytes bounds each retained buffer, not peak encoding memory.
	// Nonpositive values select the 1 MiB default. Oversized buffers are dropped
	// after the call. Dictionary retention uses a conservative entry estimate.
	MaxRetainedBytes   int
	bitmap, raw        []byte
	words, deltas, ids []uint64
	strings, entries   []string
	dict               map[string]uint64
	dictEntries        int
}

func (e *Encoder) reset() {
	limit := e.MaxRetainedBytes
	if limit <= 0 {
		limit = defaultRetainedBytes
	}
	if cap(e.bitmap) > limit {
		e.bitmap = nil
	} else {
		e.bitmap = e.bitmap[:0]
	}
	if cap(e.raw) > limit {
		e.raw = nil
	} else {
		e.raw = e.raw[:0]
	}
	if cap(e.words) > limit/8 {
		e.words = nil
	} else {
		e.words = e.words[:0]
	}
	if cap(e.deltas) > limit/8 {
		e.deltas = nil
	} else {
		e.deltas = e.deltas[:0]
	}
	if cap(e.ids) > limit/8 {
		e.ids = nil
	} else {
		e.ids = e.ids[:0]
	}
	clear(e.strings)
	clear(e.entries)
	const stringBytes = int(unsafe.Sizeof(""))
	if cap(e.strings) > limit/stringBytes {
		e.strings = nil
	} else {
		e.strings = e.strings[:0]
	}
	if cap(e.entries) > limit/stringBytes {
		e.entries = nil
	} else {
		e.entries = e.entries[:0]
	}
	e.dictEntries = max(e.dictEntries, len(e.dict))
	if e.dictEntries > limit/64 {
		e.dict = nil
		e.dictEntries = 0
	} else {
		clear(e.dict)
	}
}
