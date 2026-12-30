// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"errors"
	"fmt"
	"math"
)

// DataType is the type of a Value.
type DataType byte

// The data types of the protocol.
const (
	NoData DataType = 0
	Uint   DataType = 1   // 1 to 4 bytes
	Sint   DataType = 2   // 1 to 4 bytes, two's complement
	State  DataType = 3   // 1 to 4 bytes, for example 0 and 1 for a button
	Octets DataType = 4   // 1 to 64 bytes, usually text
	Float  DataType = 5   // 1, 2 or 4 bytes
	Bits   DataType = 6   // 1 to 8 bytes
	Info   DataType = 128 // description of an object, see ParseObjectInfo
	Error  DataType = 255 // text of 0 to 64 bytes that tells why a request failed
)

// Value is a value as it goes over the wire, high byte first.
type Value struct {
	Type DataType
	Data []byte
}

// The functions below return a value without data when the number or the size is not
// possible. Such a value is refused wherever it is used, see Value.Validate.

// UintValue returns a number of size bytes.
func UintValue(v uint32, size int) Value { return unsigned(Uint, v, size) }

// StateValue returns a state of size bytes.
func StateValue(v uint32, size int) Value { return unsigned(State, v, size) }

func unsigned(t DataType, v uint32, size int) Value {
	if size < 4 && v>>(8*max(size, 0)) != 0 {
		return Value{Type: t}
	}
	return Value{t, integer(v, size)}
}

// SintValue returns a signed number of size bytes.
func SintValue(v int32, size int) Value {
	if unused := 32 - 8*size; unused > 0 && unused < 32 && v<<unused>>unused != v {
		return Value{Type: Sint}
	}
	return Value{Sint, integer(uint32(v), size)}
}

// OctetsValue returns text of exactly size bytes: cut off, or filled with zero bytes.
func OctetsValue(s string, size int) Value {
	if size < 1 || size > 64 {
		return Value{Type: Octets}
	}
	b := make([]byte, size)
	copy(b, s)
	return Value{Octets, b}
}

// ErrorValue returns the reason why a request failed.
func ErrorValue(reason string) Value { return Value{Error, []byte(reason)} }

// integer returns the low size bytes of v, or nothing for an impossible size.
func integer(v uint32, size int) []byte {
	if size < 1 || size > 4 {
		return nil
	}
	b := make([]byte, size)
	for i := size - 1; i >= 0; i-- {
		b[i] = byte(v)
		v >>= 8
	}
	return b
}

// shortFloat describes the floats of 1 and 2 bytes.
type shortFloat struct{ mantissa, exponent, bias int }

func shortFloatOf(size int) shortFloat {
	if size == 1 {
		return shortFloat{4, 3, 3}
	}
	return shortFloat{10, 5, 15}
}

// FloatValue returns a float of 1, 2 or 4 bytes. The short ones are cut off, not
// rounded, and very small numbers differ from IEEE 754, both as in libmbn.
func FloatValue(v float32, size int) Value {
	u := math.Float32bits(v)
	switch size {
	case 4:
		return Value{Float, integer(u, 4)}
	case 1, 2:
	default:
		return Value{Type: Float}
	}
	f := shortFloatOf(size)
	largest := 1<<f.exponent - 1 // the exponent that means infinity
	exponent := max(int(u>>23&255)-127+f.bias, 0)
	fraction := u & 0x7fffff
	if exponent >= largest {
		exponent, fraction = largest, 0
	}
	return Value{Float, integer(u>>31<<(f.mantissa+f.exponent)|uint32(exponent)<<f.mantissa|fraction>>(23-f.mantissa), size)}
}

// Validate checks whether the size fits the type.
func (v Value) Validate() error {
	size := len(v.Data)
	ok := false
	switch v.Type {
	case NoData:
		ok = size == 0
	case Uint, Sint, State:
		ok = size >= 1 && size <= 4
	case Octets:
		ok = size >= 1 && size <= 64
	case Float:
		ok = size == 1 || size == 2 || size == 4
	case Bits:
		ok = size >= 1 && size <= 8
	case Error:
		ok = size <= 64
	case Info:
		ok = size >= 37 && size <= 77
	}
	if !ok {
		return fmt.Errorf("mambanet: %d bytes do not fit data type %d", size, v.Type)
	}
	return nil
}

// bits returns the data as one number. Only for values of at most 4 bytes.
func (v Value) bits() uint32 {
	var u uint32
	for _, b := range v.Data {
		u = u<<8 | uint32(b)
	}
	return u
}

// Number returns the number in a Uint, Sint, State or Float.
func (v Value) Number() (float64, error) {
	if err := v.Validate(); err != nil {
		return 0, err
	}
	u := v.bits()
	switch v.Type {
	case Uint, State:
		return float64(u), nil
	case Sint:
		unused := 32 - 8*len(v.Data)
		return float64(int32(u<<unused) >> unused), nil
	case Float:
		if len(v.Data) < 4 {
			u = expand(u, shortFloatOf(len(v.Data)))
		}
		return float64(math.Float32frombits(u)), nil
	}
	return 0, errors.New("mambanet: value is not a number")
}

// expand returns the bits of a float32 for those of a short float.
func expand(u uint32, f shortFloat) uint32 {
	exponent := u >> f.mantissa & (1<<f.exponent - 1)
	switch exponent {
	case 0:
	case 1<<f.exponent - 1:
		exponent = 255
	default:
		exponent += uint32(127 - f.bias)
	}
	return u>>(f.mantissa+f.exponent)<<31 | exponent<<23 | u&(1<<f.mantissa-1)<<(23-f.mantissa)
}

// Text returns the text of Octets or an Error, without the zero bytes that fill it up.
func (v Value) Text() string {
	if v.Type != Octets && v.Type != Error {
		return ""
	}
	text, _, _ := bytes.Cut(v.Data, []byte{0})
	return string(text)
}
