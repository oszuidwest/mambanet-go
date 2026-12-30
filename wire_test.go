// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
)

// lines returns the lines of a file with data that the original library made.
func lines(t *testing.T, name string) []string {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(raw)), "\n")
}

// reference returns the messages in a file by name.
func reference(t *testing.T, name string) map[string][]byte {
	t.Helper()
	frames := map[string][]byte{}
	for _, line := range lines(t, name) {
		name, frame, _ := strings.Cut(line, " ")
		b, err := hex.DecodeString(frame)
		if err != nil {
			t.Fatal(err)
		}
		frames[name] = b
	}
	return frames
}

func TestMessagesEqualLibmbn(t *testing.T) {
	frames := reference(t, "frames.txt")
	for n := range MaxData + 1 {
		m := Message{To: 0x1234567, From: 0x7654321, ID: uint32(n), Type: 123, Ack: n%3 == 0}
		if n%2 != 0 {
			m.To = Broadcast
		}
		for i := range n {
			m.Data = append(m.Data, byte(i*197+n))
		}
		want := frames[fmt.Sprint(n)]
		if got, err := m.MarshalBinary(); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%d bytes: got %x, want %x (%v)", n, got, want, err)
		}
		if got, err := ParseMessage(want); err != nil || !reflect.DeepEqual(got, m) {
			t.Fatalf("%d bytes: read %+v, want %+v (%v)", n, got, m, err)
		}
	}
}

func TestMessageRefuses(t *testing.T) {
	for _, m := range []Message{
		{To: 1 << 29}, {From: 1 << 28}, {ID: 1 << 21}, {Type: 1 << 14}, {Data: make([]byte, MaxData+1)},
	} {
		if b, err := m.MarshalBinary(); err == nil {
			t.Errorf("made %x of %+v", b, m)
		}
	}
	good, err := Message{To: 1, Data: []byte{255, 128, 0}}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(good)-1; i++ {
		bad := bytes.Clone(good)
		bad[i] |= 0x80
		if m, err := ParseMessage(bad); err == nil {
			t.Errorf("read %+v from %x", m, bad)
		}
	}
	bad := bytes.Clone(good)
	bad[len(bad)-2] |= 0x40 // a padding bit
	if m, err := ParseMessage(bad); err == nil {
		t.Errorf("lost a bit: read %+v from %x", m, bad)
	}
}

func TestDecoderSkipsDamage(t *testing.T) {
	good, err := Message{To: 1, Data: []byte{255, 128, 0}}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	stream := []byte{1, 2, 0x80, 1, 0xfe, 2}
	stream = append(stream, good...)
	stream = append(stream, bytes.Repeat([]byte{1}, 300)...)
	stream = append(stream, good[:8]...)
	stream = append(stream, good...)
	for _, size := range []int{1, 7, len(stream)} {
		var d Decoder
		var got []Message
		for rest := stream; len(rest) > 0; {
			n := min(size, len(rest))
			got = append(got, d.Feed(rest[:n])...)
			rest = rest[n:]
		}
		if len(got) != 2 {
			t.Errorf("%d bytes at a time: %d messages, want 2", size, len(got))
		}
	}
}

func TestShortFloatsEqualLibmbn(t *testing.T) {
	for _, line := range lines(t, "floats.txt") {
		var kind string
		var size int
		var in, want uint32
		if _, err := fmt.Sscanf(line, "%s %d %x %x", &kind, &size, &in, &want); err != nil {
			t.Fatal(line, err)
		}
		if kind == "encode" {
			if got := FloatValue(math.Float32frombits(in), size).bits(); got != want {
				t.Errorf("%s: got %x", line, got)
			}
			continue
		}
		got, err := Value{Float, integer(in, size)}.Number()
		if wanted := float64(math.Float32frombits(want)); err != nil || (got != wanted && !(math.IsNaN(got) && math.IsNaN(wanted))) {
			t.Errorf("%s: got %v (%v)", line, got, err)
		}
	}
}

func TestNumbers(t *testing.T) {
	for _, tt := range []struct {
		v    Value
		want float64
	}{
		{UintValue(1023, 2), 1023},
		{UintValue(math.MaxUint32, 4), math.MaxUint32},
		{StateValue(1, 1), 1},
		{SintValue(-1, 1), -1},
		{SintValue(-300, 2), -300},
		{SintValue(-70000, 3), -70000},
		{SintValue(math.MinInt32, 4), math.MinInt32},
		{FloatValue(-18, 2), -18},
		{FloatValue(-18.3, 4), float64(float32(-18.3))},
	} {
		if got, err := tt.v.Number(); err != nil || got != tt.want {
			t.Errorf("%+v is %v, want %v (%v)", tt.v, got, tt.want, err)
		}
	}
	for _, v := range []Value{
		{}, UintValue(1, 5), UintValue(1, 0), UintValue(256, 1), StateValue(1<<16, 2), SintValue(128, 1), SintValue(-129, 1),
		SintValue(1, -1), FloatValue(1, 3), OctetsValue("1", 1), OctetsValue("1", -1), ErrorValue("x"),
	} {
		if got, err := v.Number(); err == nil {
			t.Errorf("%+v is %v, want an error", v, got)
		}
	}
}

func TestText(t *testing.T) {
	for _, tt := range []struct {
		v    Value
		want string
	}{
		{OctetsValue("Studio 1", 32), "Studio 1"},
		{OctetsValue("Studio 1", 6), "Studio"},
		{ErrorValue("Object not found\x00"), "Object not found"},
		{UintValue(65, 1), ""},
	} {
		if got := tt.v.Text(); got != tt.want {
			t.Errorf("%+v is %q, want %q", tt.v, got, tt.want)
		}
	}
}

func TestObjectInfoEqualsLibmbn(t *testing.T) {
	frames := reference(t, "objects.txt")
	for name, object := range map[string]Object{
		"uint": {
			Description: "Fader",
			Sensor:      Range{Type: Uint, Size: 2, Max: 1023},
			Actuator:    Range{Type: Uint, Size: 2, Max: 1023, Default: 5},
		},
		"sint":   {Description: "Encoder", Sensor: Range{Type: Sint, Size: 1, Min: -128, Max: 127}},
		"state":  {Description: "Switch", Sensor: Range{Type: State, Size: 1, Max: 1}, Actuator: Range{Type: State, Size: 1, Max: 1}},
		"octets": {Description: "Display", Actuator: Range{Type: Octets, Size: 8, Max: 127}},
		"bits":   {Description: "Bits", Sensor: Range{Type: Bits, Size: 8, Max: 255}},
		"float2": {Description: "Meter", Actuator: Range{Type: Float, Size: 2, Min: -50, Max: 5, Default: -50}},
		"float4": {Description: "Level", Sensor: Range{Type: Float, Size: 4, Min: -140, Max: 10}},
	} {
		t.Run(name, func(t *testing.T) {
			n := testNode()
			n.Objects = []Object{object}
			out := ask(t, n, 7, ObjectMessage{Number: FirstObject, Action: GetInfo})
			if got, err := out[0].MarshalBinary(); err != nil || !bytes.Equal(got, frames[name]) {
				t.Errorf("got %x, want %x (%v)", got, frames[name], err)
			}
			o, err := ParseObject(out[0].Data)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := ParseObjectInfo(o.Value); err != nil || got != object {
				t.Errorf("read %+v, want %+v (%v)", got, object, err)
			}
		})
	}
}

func TestObjectInfoRefuses(t *testing.T) {
	short := Value{Info, make([]byte, 37)}
	short.Data[33], short.Data[34] = byte(Uint), 4
	wrong := Value{Info, make([]byte, 77)}
	wrong.Data[33], wrong.Data[34] = byte(Uint), 9
	for _, v := range []Value{{}, UintValue(1, 1), {Info, make([]byte, 36)}, short, wrong} {
		if o, err := ParseObjectInfo(v); err == nil {
			t.Errorf("read %+v from %+v", o, v)
		}
	}
}

func TestParseObjectRefuses(t *testing.T) {
	for name, b := range map[string][]byte{
		"empty":               {},
		"no length":           {4, 0, 66, 1},
		"too short":           {4, 0, 66, 1, 2, 1},
		"too long":            {4, 0, 66, 1, 1, 1, 1},
		"no data but longer":  {4, 0, 64, 0, 0},
		"question with data":  {4, 0, 64, 1, 1, 1},
		"command without any": {4, 0, 66, 0},
		"unknown type":        {4, 0, 66, 7, 1, 1},
		"number of 5 bytes":   {4, 0, 66, 1, 5, 1, 2, 3, 4, 5},
	} {
		if o, err := ParseObject(b); err == nil {
			t.Errorf("%s: read %+v", name, o)
		}
	}
}

func TestObjectMessageRefuses(t *testing.T) {
	for _, o := range []ObjectMessage{
		{FirstObject, GetSensor, UintValue(1, 1)},
		{FirstObject, SetActuator, Value{}},
		{FirstObject, SetActuator, UintValue(300, 1)},
	} {
		if b, err := o.MarshalBinary(); err == nil {
			t.Errorf("made %x of %+v", b, o)
		}
	}
}

func FuzzParse(f *testing.F) {
	for _, m := range []Message{
		{To: Broadcast, Data: AddressMessage{}.bytes()},
		{To: 1, Type: TypeObject, Data: []byte{4, 0, 66, 1, 1, 1}},
		{To: 1, Type: TypeObject, Data: append([]byte{4, 0, 1, 128, 37}, make([]byte, 37)...)},
	} {
		b, err := m.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		var d Decoder
		d.Feed(b)
		m, err := ParseMessage(b)
		if err != nil {
			return
		}
		if out, err := m.MarshalBinary(); err != nil || !bytes.Equal(out, b) {
			t.Fatalf("read %x, wrote %x (%v)", b, out, err)
		}
		if a, err := ParseAddress(m.Data); err == nil && !bytes.Equal(a.bytes(), m.Data) {
			t.Fatalf("address message %x became %x", m.Data, a.bytes())
		}
		if o, err := ParseObject(m.Data); err == nil {
			if out, err := o.MarshalBinary(); err != nil || !bytes.Equal(out, m.Data) {
				t.Fatalf("object message %x became %x (%v)", m.Data, out, err)
			}
			_, _ = ParseObjectInfo(o.Value)
			_, _ = o.Value.Number()
		}
	})
}
