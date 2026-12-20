// Package column implements versioned, bounded, lossless scalar column blocks.
package column

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"time"

	"github.com/golang/snappy"
	"github.com/iotopo/etsdb/point"
	klauspostSnappy "github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

const MaxRows = 4096
const (
	rawCodec byte = iota
	sameCodec
	deltaCodec
	simpleCodec
	xorCodec
	snappyCodec
	zstdCodec
	dictionaryCodec
	bitCodec
	rleCodec
)

var simpleBits = []uint{0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 30, 60}
var simpleCounts = []int{240, 120, 60, 30, 20, 15, 12, 10, 8, 7, 6, 5, 4, 3, 2, 1}

func uvar(b []byte, n uint64) []byte { return binary.AppendUvarint(b, n) }
func zz(n int64) uint64              { return uint64(n<<1) ^ uint64(n>>63) }
func unzz(n uint64) int64            { return int64(n>>1) ^ -int64(n&1) }
func simpleEncode(v []uint64) ([]byte, bool) {
	var out []byte
	for len(v) > 0 {
		ok := false
		for sel, n := range simpleCounts {
			if n > len(v) {
				continue
			}
			w := uint64(sel) << 60
			valid := true
			for i, x := range v[:n] {
				if simpleBits[sel] == 0 {
					if x != 1 {
						valid = false
						break
					}
				} else {
					if x >= uint64(1)<<simpleBits[sel] {
						valid = false
						break
					}
					w |= x << uint(i*int(simpleBits[sel]))
				}
			}
			if valid {
				out = binary.LittleEndian.AppendUint64(out, w)
				v = v[n:]
				ok = true
				break
			}
		}
		if !ok {
			return nil, false
		}
	}
	return out, true
}
func simpleDecode(b []byte, n int) ([]uint64, error) {
	out := make([]uint64, 0, n)
	for len(b) >= 8 {
		w := binary.LittleEndian.Uint64(b)
		b = b[8:]
		sel := int(w >> 60)
		count := simpleCounts[sel]
		if count > n-len(out) {
			return nil, fmt.Errorf("simple8b row overflow")
		}
		for i := 0; i < count; i++ {
			x := uint64(1)
			if simpleBits[sel] > 0 {
				x = (w >> uint(i*int(simpleBits[sel]))) & ((uint64(1) << simpleBits[sel]) - 1)
			}
			out = append(out, x)
		}
	}
	if len(b) != 0 || len(out) != n {
		return nil, fmt.Errorf("simple8b length mismatch")
	}
	return out, nil
}

type bitWriter struct {
	b []byte
	n uint
}

func (w *bitWriter) put(v uint64, n uint) {
	for i := int(n) - 1; i >= 0; i-- {
		if w.n%8 == 0 {
			w.b = append(w.b, 0)
		}
		w.b[len(w.b)-1] |= byte((v>>uint(i))&1) << uint(7-w.n%8)
		w.n++
	}
}

type bitReader struct {
	b []byte
	n uint
}

func (r *bitReader) get(n uint) (uint64, error) {
	if uint(len(r.b))*8-r.n < n {
		return 0, fmt.Errorf("truncated xor column")
	}
	var v uint64
	for range n {
		v = (v << 1) | uint64((r.b[r.n/8]>>uint(7-r.n%8))&1)
		r.n++
	}
	return v, nil
}
func gorilla(v []uint64) []byte {
	w := bitWriter{}
	w.put(v[0], 64)
	leading, trailing := uint(64), uint(0)
	for i := 1; i < len(v); i++ {
		x := v[i] ^ v[i-1]
		if x == 0 {
			w.put(0, 1)
			continue
		}
		w.put(1, 1)
		l, t := uint(bits.LeadingZeros64(x)), uint(bits.TrailingZeros64(x))
		if leading != 64 && l >= leading && t >= trailing {
			w.put(0, 1)
			w.put(x>>trailing, 64-leading-trailing)
		} else {
			w.put(1, 1)
			l = min(l, 31)
			width := 64 - l - t
			w.put(uint64(l), 5)
			w.put(uint64(width%64), 6)
			w.put(x>>t, width)
			leading, trailing = l, t
		}
	}
	return w.b
}
func ungorilla(b []byte, n int) ([]uint64, error) {
	r := bitReader{b: b}
	first, e := r.get(64)
	if e != nil {
		return nil, e
	}
	out := []uint64{first}
	l, t := uint(64), uint(0)
	for len(out) < n {
		changed, e := r.get(1)
		if e != nil {
			return nil, e
		}
		x := uint64(0)
		if changed != 0 {
			fresh, e := r.get(1)
			if e != nil {
				return nil, e
			}
			if fresh != 0 {
				a, e := r.get(5)
				if e != nil {
					return nil, e
				}
				z, e := r.get(6)
				if e != nil {
					return nil, e
				}
				if z == 0 {
					z = 64
				}
				if a+z > 64 {
					return nil, fmt.Errorf("invalid xor width")
				}
				l, t = uint(a), uint(64-a-z)
			}
			if l == 64 {
				return nil, fmt.Errorf("invalid xor reuse")
			}
			x, e = r.get(64 - l - t)
			if e != nil {
				return nil, e
			}
			x <<= t
		}
		out = append(out, out[len(out)-1]^x)
	}
	return out, nil
}

// Encode records type, null bitmap, codec, original length and checksum per column.
func Encode(values []point.Value, kind point.ValueKind) ([]byte, error) {
	var encoder Encoder
	return encoder.Encode(values, kind)
}

// Encode uses the same candidates and selection order as the standalone call.
func (encoder *Encoder) Encode(values []point.Value, kind point.ValueKind) ([]byte, error) {
	if len(values) > MaxRows {
		return nil, fmt.Errorf("too many column rows")
	}
	bitmapLen := (len(values) + 7) / 8
	if cap(encoder.bitmap) < bitmapLen {
		encoder.bitmap = make([]byte, bitmapLen)
	} else {
		encoder.bitmap = encoder.bitmap[:bitmapLen]
	}
	bitmap := encoder.bitmap
	clear(bitmap)
	raw := encoder.raw[:0]
	words := encoder.words[:0]
	strings := encoder.strings[:0]
	defer func() {
		encoder.raw = raw
		encoder.words = words
		encoder.strings = strings
		encoder.reset()
	}()
	valid := 0
	for i, v := range values {
		if v.Kind == point.KindNull {
			continue
		}
		if v.Kind != kind {
			return nil, fmt.Errorf("column type mismatch")
		}
		bitmap[i/8] |= 1 << uint(i%8)
		valid++
		switch kind {
		case point.KindInt:
			words = append(words, uint64(v.I))
			raw = binary.LittleEndian.AppendUint64(raw, uint64(v.I))
		case point.KindFloat:
			words = append(words, math.Float64bits(v.F))
			raw = binary.LittleEndian.AppendUint64(raw, math.Float64bits(v.F))
		case point.KindBool:
			if v.B {
				raw = append(raw, 1)
			} else {
				raw = append(raw, 0)
			}
		case point.KindString:
			strings = append(strings, v.S)
			raw = uvar(raw, uint64(len(v.S)))
			raw = append(raw, v.S...)
		case point.KindTime:
			raw = binary.LittleEndian.AppendUint64(raw, uint64(v.T.Unix()))
			raw = binary.LittleEndian.AppendUint32(raw, uint32(v.T.Nanosecond()))
		default:
			return nil, fmt.Errorf("unsupported column kind %d", kind)
		}
	}
	codec := rawCodec
	payload := raw
	choose := func(id byte, b []byte) {
		if len(b) < len(payload) && len(b)*10 <= len(raw)*9 {
			codec, payload = id, b
		}
	}
	if len(words) > 0 {
		same := true
		for _, v := range words {
			same = same && v == words[0]
		}
		if same {
			choose(sameCodec, binary.LittleEndian.AppendUint64(nil, words[0]))
		}
		if kind == point.KindInt && len(words) > 1 {
			delta := words[1] - words[0]
			constant := true
			if cap(encoder.deltas) < len(words)-1 {
				encoder.deltas = make([]uint64, len(words)-1)
			} else {
				encoder.deltas = encoder.deltas[:len(words)-1]
			}
			deltas := encoder.deltas
			for i := 1; i < len(words); i++ {
				d := words[i] - words[i-1]
				constant = constant && d == delta
				deltas[i-1] = zz(int64(d))
			}
			if constant {
				b := binary.LittleEndian.AppendUint64(nil, words[0])
				b = binary.LittleEndian.AppendUint64(b, delta)
				choose(deltaCodec, b)
			}
			if b, ok := simpleEncode(deltas); ok {
				choose(simpleCodec, append(binary.LittleEndian.AppendUint64(nil, words[0]), b...))
			}
		}
		if kind == point.KindFloat {
			choose(xorCodec, gorilla(words))
		}
	}
	if kind == point.KindBool && valid > 0 {
		b := make([]byte, (valid+7)/8)
		for i, x := range raw {
			b[i/8] |= x << uint(i%8)
		}
		choose(bitCodec, b)
	}
	if kind == point.KindString && valid > 0 {
		if encoder.dict == nil {
			encoder.dict = make(map[string]uint64)
		}
		dict := encoder.dict
		entries := encoder.entries[:0]
		ids := encoder.ids[:0]
		for _, x := range strings {
			v, ok := dict[x]
			if !ok {
				v = uint64(len(entries))
				dict[x] = v
				entries = append(entries, x)
			}
			ids = append(ids, v)
		}
		b := uvar(nil, uint64(len(entries)))
		for _, x := range entries {
			b = uvar(b, uint64(len(x)))
			b = append(b, x...)
		}
		for _, id := range ids {
			b = uvar(b, id)
		}
		encoder.entries = entries
		encoder.ids = ids
		choose(dictionaryCodec, b)
	}
	if valid > 0 && kind != point.KindString {
		width := 8
		if kind == point.KindBool {
			width = 1
		}
		if kind == point.KindTime {
			width = 12
		}
		var b []byte
		for i := 0; i < len(raw); {
			j := i + width
			for j < len(raw) && bytes.Equal(raw[i:i+width], raw[j:j+width]) {
				j += width
			}
			b = uvar(b, uint64((j-i)/width))
			b = append(b, raw[i:i+width]...)
			i = j
		}
		choose(rleCodec, b)
	}
	if len(raw) > 32 {
		choose(snappyCodec, snappy.Encode(nil, raw))
		if kind == point.KindInt && len(payload) > len(raw)/2 {
			enc, e := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
			if e != nil {
				return nil, e
			}
			b := enc.EncodeAll(raw, nil)
			enc.Close()
			choose(zstdCodec, b)
		}
	}
	out := make([]byte, 3, 19+len(bitmap)+len(payload))
	out[0], out[1], out[2] = 1, byte(kind), codec
	out = binary.LittleEndian.AppendUint32(out, uint32(len(values)))
	out = binary.LittleEndian.AppendUint64(out, uint64(len(raw)))
	out = append(out, bitmap...)
	out = append(out, payload...)
	out = binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(out))
	return out, nil
}
func Decode(data []byte, maxBytes int) ([]point.Value, error) {
	if len(data) < 19 || data[0] != 1 {
		return nil, fmt.Errorf("invalid column version/header")
	}
	body := data[:len(data)-4]
	if crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(data[len(data)-4:]) {
		return nil, fmt.Errorf("column checksum mismatch")
	}
	kind, codec := point.ValueKind(data[1]), data[2]
	n := int(binary.LittleEndian.Uint32(data[3:]))
	size := binary.LittleEndian.Uint64(data[7:])
	if n > MaxRows || size > uint64(maxBytes) || len(body) < 15+(n+7)/8 {
		return nil, fmt.Errorf("column size limit")
	}
	bitmap := body[15 : 15+(n+7)/8]
	b := body[15+(n+7)/8:]
	count := 0
	for i := 0; i < n; i++ {
		if bitmap[i/8]&(1<<uint(i%8)) != 0 {
			count++
		}
	}
	raw := b
	switch codec {
	case rawCodec:
	case sameCodec, deltaCodec, simpleCodec, xorCodec:
		if kind != point.KindInt && kind != point.KindFloat {
			return nil, fmt.Errorf("invalid word codec")
		}
		if uint64(count)*8 != size {
			return nil, fmt.Errorf("word column size mismatch")
		}
		var words []uint64
		switch codec {
		case sameCodec:
			if len(b) != 8 {
				return nil, fmt.Errorf("invalid constant")
			}
			words = make([]uint64, count)
			for i := range words {
				words[i] = binary.LittleEndian.Uint64(b)
			}
		case deltaCodec:
			if len(b) != 16 {
				return nil, fmt.Errorf("invalid delta")
			}
			words = make([]uint64, count)
			x, d := binary.LittleEndian.Uint64(b), binary.LittleEndian.Uint64(b[8:])
			for i := range words {
				words[i] = x
				x += d
			}
		case simpleCodec:
			if len(b) < 8 || count == 0 {
				return nil, fmt.Errorf("invalid simple8b")
			}
			ds, e := simpleDecode(b[8:], count-1)
			if e != nil {
				return nil, e
			}
			words = []uint64{binary.LittleEndian.Uint64(b)}
			for _, d := range ds {
				words = append(words, words[len(words)-1]+uint64(unzz(d)))
			}
		case xorCodec:
			if count == 0 {
				return nil, fmt.Errorf("empty xor")
			}
			var e error
			words, e = ungorilla(b, count)
			if e != nil {
				return nil, e
			}
		}
		raw = make([]byte, 0, int(size))
		for _, x := range words {
			raw = binary.LittleEndian.AppendUint64(raw, x)
		}
	case snappyCodec:
		l, e := klauspostSnappy.DecodedLen(b)
		if e != nil || uint64(l) != size {
			return nil, fmt.Errorf("invalid snappy size")
		}
		raw, e = klauspostSnappy.Decode(nil, b)
		if e != nil {
			return nil, e
		}
	case zstdCodec:
		dec, e := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(max(uint64(maxBytes), 1<<20)))
		if e != nil {
			return nil, e
		}
		raw, e = dec.DecodeAll(b, nil)
		dec.Close()
		if e != nil {
			return nil, e
		}
	case bitCodec:
		if kind != point.KindBool || len(b) != (count+7)/8 {
			return nil, fmt.Errorf("invalid bit column")
		}
		raw = make([]byte, count)
		for i := range raw {
			raw[i] = (b[i/8] >> uint(i%8)) & 1
		}
	case rleCodec:
		width := 8
		if kind == point.KindBool {
			width = 1
		}
		if kind == point.KindTime {
			width = 12
		}
		raw = make([]byte, 0, int(size))
		for len(b) > 0 {
			num, k := binary.Uvarint(b)
			if k <= 0 || num == 0 || num > uint64(count) || len(b)-k < width || num*uint64(width) > size-uint64(len(raw)) {
				return nil, fmt.Errorf("invalid RLE")
			}
			b = b[k:]
			for range num {
				raw = append(raw, b[:width]...)
			}
			b = b[width:]
		}
	case dictionaryCodec:
		if kind != point.KindString {
			return nil, fmt.Errorf("invalid dictionary kind")
		}
		num, k := binary.Uvarint(b)
		if k <= 0 || num > uint64(count) {
			return nil, fmt.Errorf("invalid dictionary")
		}
		b = b[k:]
		dict := make([]string, int(num))
		for i := range dict {
			l, k := binary.Uvarint(b)
			if k <= 0 || l > uint64(len(b)-k) {
				return nil, fmt.Errorf("invalid dictionary entry")
			}
			b = b[k:]
			dict[i] = string(b[:int(l)])
			b = b[int(l):]
		}
		raw = make([]byte, 0, int(size))
		for i := 0; i < count; i++ {
			id, k := binary.Uvarint(b)
			if k <= 0 || id >= uint64(len(dict)) {
				return nil, fmt.Errorf("invalid dictionary ID")
			}
			b = b[k:]
			x := dict[id]
			if uint64(len(raw))+uint64(len(x))+10 > size+10 {
				return nil, fmt.Errorf("dictionary expansion limit")
			}
			raw = uvar(raw, uint64(len(x)))
			raw = append(raw, x...)
		}
		if len(b) != 0 {
			return nil, fmt.Errorf("dictionary trailing bytes")
		}
	default:
		return nil, fmt.Errorf("unknown column codec %d", codec)
	}
	if uint64(len(raw)) != size {
		return nil, fmt.Errorf("decoded column length mismatch")
	}
	out := make([]point.Value, n)
	for i := range out {
		out[i] = point.NewNull()
		if bitmap[i/8]&(1<<uint(i%8)) == 0 {
			continue
		}
		switch kind {
		case point.KindInt, point.KindFloat:
			if len(raw) < 8 {
				return nil, fmt.Errorf("truncated numeric")
			}
			x := binary.LittleEndian.Uint64(raw)
			raw = raw[8:]
			if kind == point.KindInt {
				out[i] = point.NewInt(int64(x))
			} else {
				out[i] = point.NewFloat(math.Float64frombits(x))
			}
		case point.KindBool:
			if len(raw) < 1 || raw[0] > 1 {
				return nil, fmt.Errorf("invalid bool")
			}
			out[i] = point.NewBool(raw[0] != 0)
			raw = raw[1:]
		case point.KindString:
			l, k := binary.Uvarint(raw)
			if k <= 0 || l > uint64(len(raw)-k) {
				return nil, fmt.Errorf("invalid string")
			}
			raw = raw[k:]
			out[i] = point.NewString(string(raw[:int(l)]))
			raw = raw[int(l):]
		case point.KindTime:
			if len(raw) < 12 {
				return nil, fmt.Errorf("invalid time")
			}
			sec, ns := int64(binary.LittleEndian.Uint64(raw)), binary.LittleEndian.Uint32(raw[8:])
			if ns >= 1e9 {
				return nil, fmt.Errorf("invalid nanos")
			}
			out[i] = point.NewTime(time.Unix(sec, int64(ns)))
			raw = raw[12:]
		default:
			return nil, fmt.Errorf("unknown value kind")
		}
	}
	if len(raw) != 0 {
		return nil, fmt.Errorf("column trailing bytes")
	}
	return out, nil
}
