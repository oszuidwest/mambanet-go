// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// ObjectAction tells what an object message asks or answers.
type ObjectAction byte

// The object actions of the protocol. A node acknowledges a set action only if the
// message has an ID.
const (
	GetInfo           ObjectAction = 0
	InfoResponse      ObjectAction = 1
	GetEngine         ObjectAction = 2
	EngineResponse    ObjectAction = 3
	SetEngine         ObjectAction = 4
	GetFrequency      ObjectAction = 5
	FrequencyResponse ObjectAction = 6
	SetFrequency      ObjectAction = 7
	GetSensor         ObjectAction = 32
	SensorResponse    ObjectAction = 33
	SensorChanged     ObjectAction = 34
	GetActuator       ObjectAction = 64
	ActuatorResponse  ObjectAction = 65
	SetActuator       ObjectAction = 66
)

// ObjectMessage is the data of a message with TypeObject.
type ObjectMessage struct {
	Number uint16
	Action ObjectAction
	Value
}

// Validate checks whether the value is possible and belongs to the action.
func (o ObjectMessage) Validate() error {
	if !o.Action.takes(o.Type) {
		return fmt.Errorf("mambanet: data type %d does not belong to object action %d", o.Type, o.Action)
	}
	return o.Value.Validate()
}

// MarshalBinary returns the data for a Message.
func (o ObjectMessage) MarshalBinary() ([]byte, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	b := []byte{byte(o.Number >> 8), byte(o.Number), byte(o.Action), byte(o.Type)}
	if o.Type != NoData {
		b = append(b, byte(len(o.Data)))
		b = append(b, o.Data...)
	}
	return b, nil
}

// ParseObject reads the data of a message with TypeObject.
func ParseObject(b []byte) (ObjectMessage, error) {
	if len(b) < 4 {
		return ObjectMessage{}, errors.New("mambanet: object message is too short")
	}
	o := ObjectMessage{Number: binary.BigEndian.Uint16(b), Action: ObjectAction(b[2]), Value: Value{Type: DataType(b[3])}}
	if o.Type == NoData {
		if len(b) != 4 {
			return ObjectMessage{}, errors.New("mambanet: object message without data is too long")
		}
	} else {
		if len(b) < 5 || int(b[4]) != len(b)-5 {
			return ObjectMessage{}, errors.New("mambanet: object message has the wrong length")
		}
		o.Data = append([]byte(nil), b[5:]...)
	}
	if err := o.Validate(); err != nil {
		return ObjectMessage{}, err
	}
	return o, nil
}

// takes tells whether a message with this action can have data of type t.
func (a ObjectAction) takes(t DataType) bool {
	if t == Error {
		return true
	}
	switch a {
	case GetInfo, GetEngine, GetFrequency, GetSensor, GetActuator:
		return t == NoData
	case InfoResponse:
		return t == Info
	case EngineResponse, SetEngine:
		return t == Uint
	case FrequencyResponse, SetFrequency:
		return t == State
	case SensorChanged, SetActuator:
		return t != NoData
	}
	return true
}

// Range describes one direction of an object. The zero Range means that the object
// does not have that direction. For Octets and Bits, Min and Max are a hint of one
// byte, not limits on the value.
type Range struct {
	Type              DataType
	Size              int // bytes
	Min, Max, Default float64
}

// check tells whether a sensor with this range can have value v.
func (r Range) check(v Value) error {
	if r.Type == NoData {
		return errors.New("no sensor")
	}
	if v.Type != r.Type || len(v.Data) != r.Size {
		return fmt.Errorf("sensor has data type %d of %d bytes, not %d of %d", r.Type, r.Size, v.Type, len(v.Data))
	}
	if r.Type == Octets || r.Type == Bits {
		return nil
	}
	number, err := v.Number()
	if err != nil {
		return err
	}
	if !(number >= r.Min && number <= r.Max) { // also refuses a float that is not a number
		return fmt.Errorf("%v is not between %v and %v", number, r.Min, r.Max)
	}
	return nil
}

// resize returns v with the size of the range, as libmbn stores it.
func (r Range) resize(v Value) Value {
	if len(v.Data) == r.Size {
		return Value{v.Type, bytes.Clone(v.Data)}
	}
	switch v.Type {
	case Octets, Bits:
		b := make([]byte, r.Size)
		copy(b, v.Data)
		return Value{v.Type, b}
	case Float:
		number, _ := v.Number()
		return FloatValue(float32(number), r.Size)
	case Sint:
		number, _ := v.Number()
		return Value{Sint, integer(uint32(int32(number)), r.Size)}
	}
	return Value{v.Type, integer(v.bits(), r.Size)}
}

// validate checks a range that a program made.
func (r Range) validate() error {
	if r.Type == NoData {
		if r != (Range{}) {
			return errors.New("range without a data type")
		}
		return nil
	}
	if r.Type == Info || r.Type == Error || r.Size < 0 || r.Size > 64 {
		return fmt.Errorf("data type %d of %d bytes is not possible", r.Type, r.Size)
	}
	if err := (Value{r.Type, make([]byte, r.Size)}).Validate(); err != nil {
		return err
	}
	if !(r.Min <= r.Max) {
		return fmt.Errorf("minimum %v is above maximum %v", r.Min, r.Max)
	}
	if r.Type == Float {
		return nil // short floats are not exact
	}
	for _, v := range []float64{r.Min, r.Max, r.Default} {
		if got, err := r.limit(v).Number(); err != nil || got != v {
			return fmt.Errorf("%v does not fit in data type %d of %d bytes", v, r.Type, r.Size)
		}
	}
	return nil
}

// limit returns a limit as it appears in object information.
func (r Range) limit(v float64) Value {
	switch r.Type {
	case Octets, Bits:
		return UintValue(uint32(v), 1)
	case Float:
		return FloatValue(float32(v), r.Size)
	case Sint:
		return SintValue(int32(v), r.Size)
	case Uint, State:
		return unsigned(r.Type, uint32(v), r.Size)
	}
	return Value{}
}

// parseLimits reads limits from object information and returns what follows them.
func (r Range) parseLimits(b []byte, limits ...*float64) ([]byte, error) {
	t, size := r.Type, r.Size
	switch t {
	case NoData:
		return b, nil
	case Octets, Bits:
		t, size = Uint, 1
	}
	for _, limit := range limits {
		if len(b) < size {
			return nil, errors.New("mambanet: object information is too short")
		}
		v, err := Value{t, b[:size]}.Number()
		if err != nil {
			return nil, err
		}
		*limit, b = v, b[size:]
	}
	return b, nil
}

// Object is something that can be read or set in a node, such as a button, a fader
// or a display. The sensor goes from the node to the network, the actuator from the
// network to the node.
type Object struct {
	Description string // at most 32 bytes
	Frequency   byte   // how often changes are wanted: 0 is never, 1 at once, 2 to 7 slower
	Event       bool   // every enabled change is an operation, see Node.UpdateSensor
	Sensor      Range
	Actuator    Range
}

// info returns the description of the object, without the frequency.
func (o *Object) info() Value {
	services := byte(0)
	if o.Sensor.Type != NoData {
		services = 3
	}
	b := OctetsValue(o.Description, 32).Data
	b = append(b, services, byte(o.Sensor.Type), byte(o.Sensor.Size))
	b = append(b, o.Sensor.limit(o.Sensor.Min).Data...)
	b = append(b, o.Sensor.limit(o.Sensor.Max).Data...)
	b = append(b, byte(o.Actuator.Type), byte(o.Actuator.Size))
	b = append(b, o.Actuator.limit(o.Actuator.Min).Data...)
	b = append(b, o.Actuator.limit(o.Actuator.Max).Data...)
	b = append(b, o.Actuator.limit(o.Actuator.Default).Data...)
	return Value{Info, b}
}

// ParseObjectInfo reads the value of an InfoResponse.
func ParseObjectInfo(v Value) (Object, error) {
	if v.Type != Info {
		return Object{}, errors.New("mambanet: value is not object information")
	}
	if err := v.Validate(); err != nil {
		return Object{}, err
	}
	o := Object{Description: Value{Octets, v.Data[:32]}.Text()}
	b := v.Data[33:] // byte 32 has the services, which follow from the sensor
	o.Sensor.Type, o.Sensor.Size = DataType(b[0]), int(b[1])
	b, err := o.Sensor.parseLimits(b[2:], &o.Sensor.Min, &o.Sensor.Max)
	if err != nil {
		return Object{}, err
	}
	if len(b) < 2 {
		return Object{}, errors.New("mambanet: object information is too short")
	}
	o.Actuator.Type, o.Actuator.Size = DataType(b[0]), int(b[1])
	if _, err := o.Actuator.parseLimits(b[2:], &o.Actuator.Min, &o.Actuator.Max, &o.Actuator.Default); err != nil {
		return Object{}, err
	}
	return o, nil
}
