// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"time"
)

// FirstObject is the number of the first object in Node.Objects. The numbers below
// it are the standard objects that every node has, such as its name.
const FirstObject = 1024

const (
	// askEvery is the time between two requests for an address. The address server
	// ignores requests within 5 seconds of the last message of a node, and it writes
	// every request to its database.
	askEvery = 6 * time.Second
	// announceEvery is the time between two announcements of a valid address. Others
	// forget a node after 110 seconds without one.
	announceEvery = 30 * time.Second
)

// Node is one device on the network. It gets an address, answers the questions of
// others and keeps the values that they set.
//
// Fill in the exported fields before use and leave them alone after that. The
// methods are safe for concurrent use.
//
// The Axum remembers the objects of a product. Change Firmware when you change
// Objects, or it goes on with the old ones.
type Node struct {
	Identity                Identity
	Parent                  Identity // the device this node is part of, if any
	Description             string   // at most 64 bytes
	Name                    string   // others can change it, see CurrentName; at most 32 bytes
	Hardware, HardwareMinor byte
	Firmware, FirmwareMinor byte
	FPGA, FPGAMinor         byte
	Engine                  bool           // announce as an engine every second
	Server                  *AddressServer // optional, only one per network
	Objects                 []Object

	// OnActuator is called for every value that is set in an object. The
	// value has the type and size of the actuator. OnActuator may call the methods of
	// the node, including requests during Run.
	OnActuator func(number uint16, v Value)

	// OnSensor receives changes addressed to this node or broadcast.
	OnSensor func(from uint32, number uint16, v Value)
	// OnTime receives nonzero clock settings for object 17.
	OnTime func(time.Time)

	mu          sync.Mutex
	conn        *Conn
	pending     map[uint32]*request
	lastID      uint32
	service     bool
	sensors     map[uint16]reading
	clockOffset int64
	address     uint32
	engine      uint32
	valid       bool
	next        time.Time // when the next address message is due
	name        *string   // set by others
	frequency   map[uint16]byte
	actuators   map[uint16]Value
}

// Validate checks the exported fields. Conn.Run does this before it sends anything.
func (n *Node) Validate() error {
	if n == nil {
		return errors.New("mambanet: nil node")
	}
	if !n.Identity.valid() {
		return fmt.Errorf("mambanet: identity %v has a zero in it", n.Identity)
	}
	if n.Parent != (Identity{}) && !n.Parent.valid() {
		return errors.New("mambanet: incomplete parent identity")
	}
	if most := 1<<16 - FirstObject; len(n.Objects) > most {
		return fmt.Errorf("mambanet: %d objects, at most %d are possible", len(n.Objects), most)
	}
	for i := range n.Objects {
		o := &n.Objects[i]
		if err := errors.Join(o.Sensor.validate(), o.Actuator.validate()); err != nil {
			return fmt.Errorf("mambanet: object %d: %w", FirstObject+i, err)
		}
		if o.Frequency > 7 {
			return fmt.Errorf("mambanet: object %d: frequency %d is not possible", FirstObject+i, o.Frequency)
		}
	}
	return nil
}

// Address returns the address that was given to the node, and that of the
// engine it works with. ok is false as long as the node has no address.
func (n *Node) Address() (address, engine uint32, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.address, n.engine, n.valid
}

// CurrentName returns the name of the node, which others can change.
func (n *Node) CurrentName() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentName()
}

func (n *Node) currentName() string {
	if n.name != nil {
		return *n.name
	}
	return n.Name
}

// Frequency returns how often others want to hear about changes of an object,
// see Object.Frequency.
func (n *Node) Frequency(number uint16) byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentFrequency(number)
}

func (n *Node) currentFrequency(number uint16) byte {
	if f, ok := n.frequency[number]; ok {
		return f
	}
	if o := n.object(number); o != nil {
		return o.Frequency
	}
	return 0
}

// Reset gives up the address and forgets the actuator values. The next Tick asks
// for an address with address 0. The engine then looks the node up by its identity,
// so another node that got the old address in the meantime is left alone.
func (n *Node) Reset() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reset()
}

func (n *Node) attach(c *Conn) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.conn != nil {
		return false
	}
	n.conn = c
	n.reset()
	return true
}

func (n *Node) detach(c *Conn) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.conn == c {
		n.conn = nil
		n.reset()
	}
}

func (n *Node) reset() {
	n.cancelRequests()
	n.address, n.engine, n.valid, n.next, n.actuators = 0, 0, false, time.Time{}, nil
	n.sensors = nil
}

// Tick advances the 50 ms sensor timer and returns due announcements and changes.
func (n *Node) Tick(now time.Time) []Message {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []Message
	if !now.Before(n.next) {
		out = n.announce(now)
	}
	return n.flush(now, out)
}

// announce tells the address, or asks for one. It never does so with a zero in the
// identity: that fits other nodes as well, and one of them would be dropped.
func (n *Node) announce(now time.Time) []Message {
	if !n.Identity.valid() {
		return nil
	}
	started := n.Server != nil && !n.valid
	if started {
		n.address, n.valid = ServerAddress, true
	}
	a := AddressMessage{Identity: n.Identity, Action: AddressInfo, Address: n.address, Engine: n.engine}
	n.next = now.Add(askEvery)
	if n.Engine {
		a.Services |= ServiceEngine
	}
	if n.Server != nil {
		a.Services |= ServiceServer
	}
	if n.valid {
		a.Services |= ServiceValid
		n.next = now.Add(announceEvery)
		if n.Engine {
			n.next = now.Add(time.Second)
		}
	}
	out := []Message{{To: Broadcast, From: n.address, Type: TypeAddress, Data: a.bytes()}}
	if started {
		// Hear which addresses are taken before somebody asks for a new one.
		ping := AddressMessage{Action: AddressPing}
		out = append(out, Message{To: Broadcast, From: n.address, Type: TypeAddress, Data: ping.bytes()})
	}
	return out
}

// Handle processes a message from the network and returns the messages to send back.
// It ignores messages for other nodes. An error can mean a damaged message
// or a failure to load or save an address assignment.
func (n *Node) Handle(m Message, now time.Time) ([]Message, error) {
	return n.handle(m, now, func(f func()) { f() })
}

func (n *Node) handle(m Message, now time.Time, post func(func())) ([]Message, error) {
	switch m.Type {
	case TypeAddress:
		return n.handleAddress(m, now)
	case TypeObject:
		return n.handleObject(m, now, post)
	}
	return nil, nil
}

func (n *Node) handleAddress(m Message, now time.Time) ([]Message, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}
	a, _ := ParseAddress(m.Data)
	if a.Action == AddressInfo && n.Server != nil && a.Identity != n.Identity {
		return n.Server.handle(a, now)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case a.Action == AddressPing && (m.To == Broadcast || m.To == n.address) && n.pinged(a):
		if !n.valid && now.Before(n.next) {
			return nil, nil
		}
		return n.announce(now), nil
	case a.Action == AddressAssign && a.Identity == n.Identity && n.Server == nil:
		if a.Address != n.address || a.Services&ServiceValid == 0 {
			n.cancelRequests()
			n.sensors = nil
		}
		n.address, n.engine = a.Address, a.Engine
		n.valid = a.Services&ServiceValid != 0
		return n.announce(now), nil
	}
	return nil, nil
}

// pinged tells whether a ping is meant for this node. A field with 0 fits every
// node; the engine finds all nodes that way when it starts.
func (n *Node) pinged(a AddressMessage) bool {
	return (a.Manufacturer == 0 || a.Manufacturer == n.Identity.Manufacturer) &&
		(a.Product == 0 || a.Product == n.Identity.Product) &&
		(a.Unique == 0 || a.Unique == n.Identity.Unique) &&
		(a.Address == 0 || a.Address == n.address) &&
		(a.Engine == 0 || a.Engine == n.engine)
}

func (n *Node) handleObject(m Message, now time.Time, post func(func())) ([]Message, error) {
	n.mu.Lock()
	if !n.valid || m.From == n.address || (m.To != n.address && m.To != Broadcast) {
		n.mu.Unlock()
		return nil, nil
	}
	from := n.address
	o, err := ParseObject(m.Data)
	if err == nil && m.Ack && m.To == n.address {
		n.ack(m, o)
	}
	if err != nil || m.Ack || o.Type == Error {
		n.mu.Unlock()
		return nil, err
	}
	action, value := n.answer(o, now)
	n.mu.Unlock()

	if o.Action == SetActuator && value.Type != Error {
		n.notifyActuator(o.Number, value, post)
	}
	if o.Action == SensorChanged && n.OnSensor != nil {
		v := Value{o.Type, bytes.Clone(o.Data)}
		post(func() { n.OnSensor(m.From, o.Number, v) })
		if m.ID != 0 {
			action, value = SensorResponse, o.Value
		}
	}
	return objectReply(m, from, o, action, value)
}

func (n *Node) notifyActuator(number uint16, v Value, post func(func())) {
	if n.OnActuator != nil && n.object(number) != nil {
		v.Data = bytes.Clone(v.Data)
		post(func() { n.OnActuator(number, v) })
	}
	if number == 17 && v.bits() != 0 && n.OnTime != nil {
		post(func() { n.OnTime(time.Unix(int64(v.bits()), 0)) })
	}
}

func objectReply(m Message, from uint32, o ObjectMessage, action ObjectAction, value Value) ([]Message, error) {
	set := o.Action == SetActuator || o.Action == SetFrequency
	if action == noReply || (set && m.ID == 0 && value.Type != Error) {
		return nil, nil
	}
	data, err := ObjectMessage{o.Number, action, value}.MarshalBinary()
	if err != nil {
		return nil, err
	}
	return []Message{{To: m.From, From: from, ID: m.ID, Ack: m.ID != 0, Type: TypeObject, Data: data}}, nil
}

const noReply ObjectAction = 255

// answer carries out an object message and returns the action and value of the reply.
func (n *Node) answer(o ObjectMessage, now time.Time) (ObjectAction, Value) {
	switch o.Action {
	case GetInfo:
		if object := n.object(o.Number); object != nil {
			return InfoResponse, object.info()
		}
		return InfoResponse, ErrorValue("Object not found\x00")
	case GetEngine:
		return EngineResponse, UintValue(0, 4)
	case SetEngine:
		return EngineResponse, ErrorValue("Not implemented\x00")
	case GetFrequency:
		return FrequencyResponse, n.frequencyValue(o.Number)
	case SetFrequency:
		return FrequencyResponse, n.setFrequency(o)
	case GetSensor:
		return SensorResponse, n.sensor(o.Number)
	case GetActuator:
		return ActuatorResponse, n.actuator(o.Number, now)
	case SetActuator:
		return ActuatorResponse, n.setActuator(o, now)
	}
	return noReply, Value{}
}

// object returns the object with this number, or nil if it does not exist.
func (n *Node) object(number uint16) *Object {
	i := int(number) - FirstObject
	if i < 0 || i >= len(n.Objects) {
		return nil
	}
	return &n.Objects[i]
}

func (n *Node) frequencyValue(number uint16) Value {
	if n.object(number) == nil {
		return ErrorValue("Object not found\x00")
	}
	return StateValue(uint32(n.currentFrequency(number)), 1)
}

func (n *Node) setFrequency(o ObjectMessage) Value {
	if n.object(o.Number) != nil {
		if len(o.Data) != 1 || o.Data[0] > 7 {
			return ErrorValue("Invalid frequency\x00")
		}
		if n.frequency == nil {
			n.frequency = make(map[uint16]byte)
		}
		n.frequency[o.Number] = o.Data[0]
		if r, ok := n.sensors[o.Number]; ok && o.Data[0] == 0 {
			r.pending = false
			n.sensors[o.Number] = r
		}
	}
	return n.frequencyValue(o.Number)
}

// sensor returns the value of a sensor.
func (n *Node) sensor(number uint16) Value {
	switch number {
	case 0:
		return OctetsValue(n.Description, 64)
	case 1, 14: // the name and the engine address are actuators
		return Value{}
	case 2:
		return UintValue(uint32(n.Identity.Manufacturer), 2)
	case 3:
		return UintValue(uint32(n.Identity.Product), 2)
	case 4:
		return UintValue(uint32(n.Identity.Unique), 2)
	case 5, 6, 7, 8, 9, 10:
		versions := [...]byte{n.Hardware, n.HardwareMinor, n.Firmware, n.FirmwareMinor, n.FPGA, n.FPGAMinor}
		return UintValue(uint32(versions[number-5]), 1)
	case 11: // major version of the protocol, the minor version is object 12
		return UintValue(1, 1)
	case 12:
		return UintValue(0, 1)
	case 13:
		return UintValue(uint32(len(n.Objects)), 2)
	case 15:
		p := n.Parent
		return Value{Octets, []byte{
			byte(p.Manufacturer >> 8), byte(p.Manufacturer),
			byte(p.Product >> 8), byte(p.Product),
			byte(p.Unique >> 8), byte(p.Unique),
		}}
	case 16: // service request: somebody pressed the button that shows which device this is
		if n.service {
			return StateValue(1, 1)
		}
		return StateValue(0, 1)
	}
	if n.object(number) != nil {
		if r, ok := n.sensors[number]; ok {
			return r.value
		}
		// libmbn answers with the last value, or 0. The Axum engine treats that
		// answer as an operation, so a node that just started would turn the
		// monitor speakers down. An error does no harm.
		return ErrorValue("Value not known")
	}
	return ErrorValue("Object not found")
}

// actuator returns the value of an actuator.
func (n *Node) actuator(number uint16, now time.Time) Value {
	switch number {
	case 1:
		return OctetsValue(n.currentName(), 32)
	case 14:
		return UintValue(n.engine, 4)
	case 17:
		return UintValue(uint32(now.Unix()+n.clockOffset), 4)
	}
	object := n.object(number)
	if object == nil {
		return ErrorValue("Object not found")
	}
	if v, ok := n.actuators[number]; ok {
		return v
	}
	if a := object.Actuator; a.Type != Octets && a.Type != Bits {
		return a.limit(a.Default)
	}
	return Value{object.Actuator.Type, OctetsValue("", object.Actuator.Size).Data}
}

// setActuator stores a value and returns the acknowledgement. Like libmbn it checks
// the type, not the range.
func (n *Node) setActuator(o ObjectMessage, now time.Time) Value {
	object := n.object(o.Number)
	switch {
	case o.Number == 1 && o.Type == Octets && len(o.Data) <= 32:
		name := o.Text()
		n.name = &name
	case o.Number == 14 && o.Type == Uint && len(o.Data) == 4:
		engine := o.bits()
		if engine >= Broadcast {
			return ErrorValue("Invalid engine address")
		}
		n.engine = engine
	case o.Number == 17 && o.Type == Uint && len(o.Data) == 4:
		// Keep the clock local to this node.
		if o.bits() != 0 {
			n.clockOffset = int64(o.bits()) - now.Unix()
		}
	case object != nil && object.Actuator.Type != NoData && object.Actuator.Type == o.Type:
		if n.actuators == nil {
			n.actuators = make(map[uint16]Value)
		}
		n.actuators[o.Number] = object.Actuator.resize(o.Value)
		return n.actuators[o.Number]
	default:
		return ErrorValue("Not implemented")
	}
	return o.Value
}

// SetServiceRequest changes the local service button, standard sensor 16.
func (n *Node) SetServiceRequest(active bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.service = active
}

// SensorMessage only builds a frame. Use UpdateSensor to apply the frequency
// and remember a reading. Changes go to the default engine or to everyone
// if the node has no default engine.
func (n *Node) SensorMessage(number uint16, v Value) (Message, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sensorMessage(number, v)
}

func (n *Node) sensorMessage(number uint16, v Value) (Message, error) {
	if !n.valid {
		return Message{}, ErrNoAddress
	}
	object := n.object(number)
	if object == nil {
		return Message{}, fmt.Errorf("mambanet: object %d does not exist", number)
	}
	if err := object.Sensor.check(v); err != nil {
		return Message{}, fmt.Errorf("mambanet: object %d: %w", number, err)
	}
	data, err := ObjectMessage{number, SensorChanged, v}.MarshalBinary()
	if err != nil {
		return Message{}, err
	}
	to := n.engine
	if to == 0 {
		to = Broadcast
	}
	return Message{To: to, From: n.address, Type: TypeObject, Data: data}, nil
}

// ErrNoAddress means that the node has not been given an address yet.
var ErrNoAddress = errors.New("mambanet: node has no address")
