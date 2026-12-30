// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

var start = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// testNode has the objects of testdata/messages.txt: display, encoder, button and fader.
func testNode() *Node {
	n := &Node{
		Identity: Identity{1, 1000, 5}, Parent: Identity{1, 1001, 1}, Name: "Faders", Firmware: 2,
		Objects: make([]Object, 120), address: 4, engine: 2, valid: true,
	}
	n.Objects[0].Actuator = Range{Type: Octets, Size: 8, Max: 127}
	n.Objects[8].Sensor = Range{Type: Sint, Size: 1, Min: -128, Max: 127}
	n.Objects[16].Sensor = Range{Type: State, Size: 1, Max: 1}
	n.Objects[80] = Object{
		Frequency: 1,
		Sensor:    Range{Type: Uint, Size: 2, Max: 1023},
		Actuator:  Range{Type: Uint, Size: 2, Max: 1023, Default: 5},
	}
	return n
}

// ask sends an object message from the engine to the node and returns the reply.
func ask(t *testing.T, n *Node, id uint32, o ObjectMessage) []Message {
	t.Helper()
	data, err := o.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	out, err := n.Handle(Message{To: 4, From: 2, ID: id, Type: TypeObject, Data: data}, start)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// value returns the value in the reply to a question.
func value(t *testing.T, n *Node, number uint16, action ObjectAction) Value {
	t.Helper()
	out := ask(t, n, 1, ObjectMessage{Number: number, Action: action})
	if len(out) != 1 || !out[0].Ack || out[0].ID != 1 || out[0].To != 2 {
		t.Fatalf("reply %+v", out)
	}
	o, err := ParseObject(out[0].Data)
	if err != nil {
		t.Fatal(err)
	}
	return o.Value
}

func TestSensorMessagesEqualLibmbn(t *testing.T) {
	frames := reference(t, "messages.txt")
	for _, tt := range []struct {
		name   string
		number uint16
		value  Value
		engine uint32
	}{
		{"button", 1040, StateValue(1, 1), 2},
		{"encoder", 1032, SintValue(-1, 1), 2},
		{"fader", 1104, UintValue(1023, 2), 0}, // engine not known, so to everyone
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := testNode()
			n.engine = tt.engine
			m, err := n.SensorMessage(tt.number, tt.value)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := m.MarshalBinary(); err != nil || !bytes.Equal(got, frames[tt.name]) {
				t.Errorf("got %x, want %x (%v)", got, frames[tt.name], err)
			}
		})
	}
}

func TestRepliesEqualLibmbn(t *testing.T) {
	frames := reference(t, "messages.txt")
	for name, o := range map[string]ObjectMessage{
		"firmware":    {7, GetSensor, Value{}},
		"objects":     {13, GetSensor, Value{}},
		"parent":      {15, GetSensor, Value{}},
		"engine":      {14, GetActuator, Value{}},
		"frequency":   {1104, GetFrequency, Value{}},
		"unknown":     {1144, GetInfo, Value{}},
		"acknowledge": {1104, SetActuator, UintValue(512, 2)},
		"wrongtype":   {1104, SetActuator, StateValue(1, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			out := ask(t, testNode(), 7, o)
			if len(out) != 1 {
				t.Fatalf("%d replies", len(out))
			}
			if got, err := out[0].MarshalBinary(); err != nil || !bytes.Equal(got, frames[name]) {
				t.Errorf("got %x, want %x (%v)", got, frames[name], err)
			}
		})
	}
}

func TestSensorMessageRefuses(t *testing.T) {
	for name, tt := range map[string]struct {
		number uint16
		value  Value
	}{
		"above the range": {1104, UintValue(1024, 2)},
		"below the range": {1104, SintValue(-1, 2)},
		"wrong size":      {1104, UintValue(1, 1)},
		"no sensor":       {1024, OctetsValue("text", 8)},
		"unknown object":  {1144, StateValue(1, 1)},
		"standard object": {14, UintValue(1, 4)},
	} {
		if m, err := testNode().SensorMessage(tt.number, tt.value); err == nil {
			t.Errorf("%s: made %+v", name, m)
		}
	}
	n := testNode()
	n.Reset()
	if _, err := n.SensorMessage(1104, UintValue(1, 2)); !errors.Is(err, ErrNoAddress) {
		t.Errorf("without an address: %v", err)
	}
}

func TestActuators(t *testing.T) {
	n := testNode()
	var got []string
	n.OnActuator = func(number uint16, v Value) {
		if _, _, ok := n.Address(); !ok { // must not hang
			t.Error("no address")
		}
		got = append(got, fmt.Sprintf("%d %v", number, v.Data))
	}
	if v := value(t, n, 1104, GetActuator); !bytes.Equal(v.Data, []byte{0, 5}) {
		t.Errorf("before any value: %v, want the default", v)
	}
	if v := value(t, n, 1024, GetActuator); !bytes.Equal(v.Data, make([]byte, 8)) {
		t.Errorf("display before any text: %v", v)
	}
	if out := ask(t, n, 0, ObjectMessage{1104, SetActuator, UintValue(700, 2)}); len(out) != 0 {
		t.Errorf("acknowledged a message without an ID: %+v", out)
	}
	if v := value(t, n, 1104, GetActuator); !bytes.Equal(v.Data, []byte{2, 188}) {
		t.Errorf("after setting 700: %v", v)
	}
	ask(t, n, 0, ObjectMessage{1104, SetActuator, StateValue(1, 1)}) // wrong type
	ask(t, n, 0, ObjectMessage{1, SetActuator, OctetsValue("Left", 32)})
	if len(got) != 1 || got[0] != "1104 [2 188]" {
		t.Errorf("reported %v, want only 1104 with 700", got)
	}
	if name := n.CurrentName(); name != "Left" {
		t.Errorf("name %q, want Left", name)
	}
}

func TestActuatorHasItsOwnSize(t *testing.T) {
	n := testNode()
	n.Objects = []Object{
		{Actuator: Range{Type: Uint, Size: 2, Max: 1023}},
		{Actuator: Range{Type: Sint, Size: 4, Min: -9, Max: 9}},
		{Actuator: Range{Type: Octets, Size: 4}},
		{Actuator: Range{Type: Float, Size: 2, Min: -9, Max: 9}},
		{Actuator: Range{Type: State, Size: 1, Max: 1}},
	}
	for i, tt := range []struct{ set, want Value }{
		{UintValue(7, 1), UintValue(7, 2)},
		{SintValue(-3, 1), SintValue(-3, 4)},
		{OctetsValue("AB", 2), OctetsValue("AB", 4)},
		{FloatValue(-2, 4), FloatValue(-2, 2)},
		{StateValue(14, 2), StateValue(14, 1)},
	} {
		number := uint16(FirstObject + i)
		var got Value
		n.OnActuator = func(_ uint16, v Value) {
			got = Value{v.Type, bytes.Clone(v.Data)}
			v.Data[0]++ // must not change what the node keeps
		}
		ask(t, n, 0, ObjectMessage{number, SetActuator, tt.set})
		if kept := value(t, n, number, GetActuator); !reflect.DeepEqual(got, tt.want) || !reflect.DeepEqual(kept, tt.want) {
			t.Errorf("set to %v: reported %v and kept %v, want %v", tt.set, got, kept, tt.want)
		}
	}
}

func TestValidate(t *testing.T) {
	if err := testNode().Validate(); err != nil {
		t.Error(err)
	}
	for name, change := range map[string]func(*Node){
		"no manufacturer":     func(n *Node) { n.Identity.Manufacturer = 0 },
		"no product":          func(n *Node) { n.Identity.Product = 0 },
		"no unique number":    func(n *Node) { n.Identity.Unique = 0 },
		"too many objects":    func(n *Node) { n.Objects = make([]Object, 1<<16-FirstObject+1) },
		"frequency":           func(n *Node) { n.Objects[0].Frequency = 8 },
		"negative size":       func(n *Node) { n.Objects[0].Actuator.Size = -1 },
		"no size":             func(n *Node) { n.Objects[0].Actuator.Size = 0 },
		"size without a type": func(n *Node) { n.Objects[1].Sensor.Size = 1 },
		"type of an error":    func(n *Node) { n.Objects[0].Actuator.Type = Error },
		"limits swapped":      func(n *Node) { n.Objects[8].Sensor.Max = -200 },
		"limit too high":      func(n *Node) { n.Objects[16].Sensor.Max = 256 },
		"limit below zero":    func(n *Node) { n.Objects[16].Sensor.Min = -1 },
		"broken default":      func(n *Node) { n.Objects[80].Actuator.Default = 1.5 },
	} {
		n := testNode()
		change(n)
		if err := n.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// The console would drop another node: zero fits all of them.
func TestNeverAnnouncesZeroIdentity(t *testing.T) {
	if out := new(Node).Tick(start); len(out) != 0 {
		t.Errorf("sent %+v", out)
	}
}

// The Axum engine treats the answer as an operation, so no value may go out.
func TestSensorIsNotTold(t *testing.T) {
	n := testNode()
	if _, err := n.SensorMessage(1104, UintValue(700, 2)); err != nil {
		t.Fatal(err)
	}
	if v := value(t, n, 1104, GetSensor); v.Type != Error {
		t.Errorf("answered with %+v, want an error", v)
	}
}

func TestSetEngineAndFrequency(t *testing.T) {
	n := testNode()
	ask(t, n, 1, ObjectMessage{14, SetActuator, UintValue(99, 4)})
	ask(t, n, 1, ObjectMessage{14, SetActuator, UintValue(Broadcast, 4)}) // refused
	if m, err := n.SensorMessage(1104, UintValue(1, 2)); err != nil || m.To != 99 {
		t.Errorf("sensor message to %d, want the new engine 99 (%v)", m.To, err)
	}
	if f := n.Frequency(1104); f != 1 {
		t.Errorf("frequency %d, want 1", f)
	}
	ask(t, n, 1, ObjectMessage{1104, SetFrequency, StateValue(3, 1)})
	ask(t, n, 1, ObjectMessage{1104, SetFrequency, StateValue(8, 1)}) // refused
	if f := n.Frequency(1104); f != 3 {
		t.Errorf("frequency %d, want 3", f)
	}
}

func TestIgnoresMessagesForOthers(t *testing.T) {
	question, err := ObjectMessage{Number: 7, Action: GetSensor}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for name, m := range map[string]Message{
		"other node":       {To: 5, From: 2, ID: 1, Type: TypeObject, Data: question},
		"from itself":      {To: 4, From: 4, ID: 1, Type: TypeObject, Data: question},
		"acknowledgement":  {To: 4, From: 2, ID: 1, Ack: true, Type: TypeObject, Data: question},
		"other type":       {To: 4, From: 2, ID: 1, Type: 2, Data: question},
		"error for a node": {To: 4, From: 2, ID: 1, Type: TypeObject, Data: []byte{0, 7, 33, 255, 0}},
	} {
		if out, err := testNode().Handle(m, start); err != nil || len(out) != 0 {
			t.Errorf("%s: %+v (%v)", name, out, err)
		}
	}
	if out, err := testNode().Handle(Message{To: 4, From: 2, Type: TypeObject}, start); err == nil {
		t.Errorf("empty message: %+v, want an error", out)
	}
}

func TestAddressLifecycle(t *testing.T) {
	n := testNode()
	n.Reset()
	announced := func(now time.Time) (AddressMessage, bool) {
		t.Helper()
		out := n.Tick(now)
		if len(out) == 0 {
			return AddressMessage{}, false
		}
		a, err := ParseAddress(out[0].Data)
		if err != nil || out[0].To != Broadcast {
			t.Fatalf("announcement %+v (%v)", out[0], err)
		}
		return a, true
	}
	if a, ok := announced(start); !ok || a != (AddressMessage{Identity: n.Identity}) {
		t.Fatalf("after Reset: %+v %v, want a request with address 0", a, ok)
	}
	if _, ok := announced(start.Add(5900 * time.Millisecond)); ok {
		t.Error("asked again within 6 seconds")
	}
	if _, ok := announced(start.Add(6 * time.Second)); !ok {
		t.Error("did not ask again after 6 seconds")
	}
	assign := AddressMessage{Identity: n.Identity, Action: AddressAssign, Address: 8, Engine: 2, Services: ServiceValid}
	other := assign
	other.Unique++
	outside := assign
	outside.Address = Broadcast
	for _, a := range []AddressMessage{other, outside} {
		out, _ := n.Handle(Message{To: Broadcast, Data: a.bytes()}, start)
		if _, _, ok := n.Address(); ok || len(out) != 0 {
			t.Errorf("accepted %+v", a)
		}
	}
	out, err := n.Handle(Message{To: Broadcast, Data: assign.bytes()}, start)
	if address, engine, ok := n.Address(); err != nil || len(out) != 1 || !ok || address != 8 || engine != 2 {
		t.Fatalf("after assignment: address %d, engine %d, %v (%v)", address, engine, ok, err)
	}
	if a, err := ParseAddress(out[0].Data); err != nil || a.Services != ServiceValid || a.Address != 8 {
		t.Errorf("confirmed with %+v (%v)", a, err)
	}
	if _, ok := announced(start.Add(29 * time.Second)); ok {
		t.Error("announced within 30 seconds")
	}
	if _, ok := announced(start.Add(30 * time.Second)); !ok {
		t.Error("no announcement after 30 seconds")
	}
}

func TestPing(t *testing.T) {
	for name, tt := range map[string]struct {
		ping AddressMessage
		want int
	}{
		"everyone":      {AddressMessage{}, 1},
		"this node":     {AddressMessage{Identity: Identity{1, 1000, 5}, Address: 4, Engine: 2}, 1},
		"other product": {AddressMessage{Identity: Identity{1, 1002, 0}}, 0},
		"other address": {AddressMessage{Address: 5}, 0},
	} {
		tt.ping.Action = AddressPing
		out, err := testNode().Handle(Message{To: Broadcast, From: 2, Data: tt.ping.bytes()}, start)
		if err != nil || len(out) != tt.want {
			t.Errorf("%s: %d replies, want %d (%v)", name, len(out), tt.want, err)
		}
	}
}
