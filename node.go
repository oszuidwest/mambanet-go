// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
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
	// announceEvery is the time between two announcements of a valid address. The
	// console drops a node after 110 seconds without one.
	announceEvery = 30 * time.Second
)

// Node is one device on the network. It gets an address, answers the questions of
// the console and keeps the values that the console sets.
//
// Fill in the exported fields before use and leave them alone after that. The
// methods are safe for concurrent use.
//
// The console remembers the objects of a product. Change Firmware when you change
// Objects, or it goes on with the old ones.
type Node struct {
	Identity    Identity
	Parent      Identity // the device this node is part of, if any
	Description string   // at most 64 bytes
	Name        string   // the console can change it, see CurrentName; at most 32 bytes
	Firmware    byte     // major version
	Objects     []Object

	// OnActuator is called for every value that the console sets in an object. The
	// value has the type and size of the actuator. OnActuator may call the methods of
	// the node, but nothing is received until it returns.
	OnActuator func(number uint16, v Value)

	mu        sync.Mutex
	address   uint32
	engine    uint32
	valid     bool
	next      time.Time // when the next address message is due
	name      *string   // set by the console
	frequency map[uint16]byte
	actuators map[uint16]Value
}

// Validate checks the exported fields. Conn.Run does this before it sends anything.
func (n *Node) Validate() error {
	if !n.Identity.valid() {
		return fmt.Errorf("mambanet: identity %v has a zero in it", n.Identity)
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

// Address returns the address that the console gave to the node, and that of the
// engine it works with. ok is false as long as the node has no address.
func (n *Node) Address() (address, engine uint32, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.address, n.engine, n.valid
}

// CurrentName returns the name of the node, which the console can change.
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

// Frequency returns how often the console wants to hear about changes of an object,
// see Object.Frequency. The node does not enforce it.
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
	n.address, n.engine, n.valid, n.next, n.actuators = 0, 0, false, time.Time{}, nil
}

// Tick returns the address message that a node sends now and then, or nothing if it
// is not due yet. Call it about once a second.
func (n *Node) Tick(now time.Time) []Message {
	n.mu.Lock()
	defer n.mu.Unlock()
	if now.Before(n.next) {
		return nil
	}
	return n.announce(now)
}

// announce tells the address, or asks for one. It never does so with a zero in the
// identity: that fits other nodes as well, and the console would drop one of them.
func (n *Node) announce(now time.Time) []Message {
	if !n.Identity.valid() {
		return nil
	}
	a := AddressMessage{Identity: n.Identity, Action: AddressInfo, Address: n.address, Engine: n.engine}
	n.next = now.Add(askEvery)
	if n.valid {
		a.Services = ServiceValid
		n.next = now.Add(announceEvery)
	}
	return []Message{{To: Broadcast, From: n.address, Type: TypeAddress, Data: a.bytes()}}
}

// Handle processes a message from the console and returns the messages to send back.
// It ignores messages for other nodes. An error means that the message was damaged
// or made no sense; the node just goes on.
func (n *Node) Handle(m Message, now time.Time) ([]Message, error) {
	switch m.Type {
	case TypeAddress:
		return n.handleAddress(m, now)
	case TypeObject:
		return n.handleObject(m, now)
	}
	return nil, nil
}

func (n *Node) handleAddress(m Message, now time.Time) ([]Message, error) {
	a, err := ParseAddress(m.Data)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case a.Action == AddressPing && n.pinged(a):
		return n.announce(now), nil
	case a.Action == AddressAssign && a.Identity == n.Identity:
		if a.Address >= Broadcast || a.Engine >= Broadcast {
			return nil, errors.New("mambanet: assigned address is out of range")
		}
		n.address, n.engine = a.Address, a.Engine
		n.valid = a.Services&ServiceValid != 0 && a.Address != 0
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

func (n *Node) handleObject(m Message, now time.Time) ([]Message, error) {
	n.mu.Lock()
	if m.Ack || !n.valid || m.From == n.address || (m.To != n.address && m.To != Broadcast) {
		n.mu.Unlock()
		return nil, nil
	}
	from := n.address
	o, err := ParseObject(m.Data)
	if err != nil || o.Type == Error {
		n.mu.Unlock()
		return nil, err
	}
	action, value := n.answer(o, now)
	n.mu.Unlock()

	if object := n.object(o.Number); object != nil && o.Action == SetActuator && value.Type != Error && n.OnActuator != nil {
		n.OnActuator(o.Number, object.Actuator.resize(o.Value))
	}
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
		return ActuatorResponse, n.setActuator(o)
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
	case 7:
		return UintValue(uint32(n.Firmware), 1)
	case 11: // major version of the protocol, the minor version is object 12
		return UintValue(1, 1)
	case 5, 6, 8, 9, 10, 12: // versions of hardware and firmware that we do not have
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
		return StateValue(0, 1)
	}
	if n.object(number) != nil {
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
		return UintValue(uint32(now.Unix()), 4)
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
func (n *Node) setActuator(o ObjectMessage) Value {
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
		// The console tells the time. There is no clock here to set.
	case object != nil && object.Actuator.Type != NoData && object.Actuator.Type == o.Type:
		if n.actuators == nil {
			n.actuators = make(map[uint16]Value)
		}
		n.actuators[o.Number] = object.Actuator.resize(o.Value)
	default:
		return ErrorValue("Not implemented")
	}
	return o.Value
}

// SensorMessage returns the message that tells the console about an operation on an
// object, for example that a button is pressed. It goes to the engine, or to
// everyone as long as the engine is not known.
func (n *Node) SensorMessage(number uint16, v Value) (Message, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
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

// ErrNoAddress means that the console has not given the node an address yet.
var ErrNoAddress = errors.New("mambanet: node has no address")
