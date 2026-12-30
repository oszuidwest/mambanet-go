// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

var (
	// ErrNoReply means the node did not acknowledge a request in time.
	ErrNoReply = errors.New("mambanet: no acknowledgement")
	// ErrReplaced means a later request set the same object to something else.
	ErrReplaced = errors.New("mambanet: replaced by a later request")

	errReplied = errors.New("mambanet: acknowledged")
)

type request struct {
	to               uint32
	number           uint16
	action, response ObjectAction
	reply            Value
	end              context.CancelCauseFunc // with errReplied once reply is set
}

func (n *Node) ack(m Message, o ObjectMessage) {
	r := n.pending[m.ID]
	if r == nil || r.to != m.From || r.number != o.Number || r.response != o.Action {
		return
	}
	delete(n.pending, m.ID)
	r.reply = o.Value
	r.end(errReplied)
}

func (n *Node) cancelRequests() {
	for _, r := range n.pending {
		r.end(ErrNoAddress)
	}
	clear(n.pending)
}

func (n *Node) register(r *request) (conn *Conn, from, id uint32, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.valid || n.conn == nil {
		return nil, 0, 0, ErrNoAddress
	}
	if r.to == 0 || r.to >= Broadcast || r.to == n.address {
		return nil, 0, 0, fmt.Errorf("mambanet: invalid destination %d", r.to)
	}
	// Repeating an old value could undo the new one. libmbn also stops doing that.
	if r.action == SetActuator || r.action == SetFrequency {
		for id, old := range n.pending {
			if old.to == r.to && old.number == r.number && old.action == r.action {
				delete(n.pending, id)
				old.end(ErrReplaced)
				break
			}
		}
	}
	if len(n.pending) >= 4096 {
		return nil, 0, 0, errors.New("mambanet: too many pending requests")
	}
	if n.pending == nil {
		n.pending = make(map[uint32]*request)
	}
	for {
		n.lastID = n.lastID%0x1fffff + 1
		if n.pending[n.lastID] == nil {
			break
		}
	}
	n.pending[n.lastID] = r
	return n.conn, n.address, n.lastID, nil
}

func (n *Node) request(ctx context.Context, to uint32, o ObjectMessage, response ObjectAction) (Value, error) {
	data, err := o.MarshalBinary()
	if err != nil {
		return Value{}, err
	}
	if err := ctx.Err(); err != nil {
		return Value{}, err // before it replaces another request
	}
	ctx, end := context.WithCancelCause(ctx)
	defer end(nil)
	r := &request{to: to, number: o.Number, action: o.Action, response: response, end: end}
	c, from, id, err := n.register(r)
	if err != nil {
		return Value{}, err
	}
	defer func() {
		n.mu.Lock()
		if n.pending[id] == r {
			delete(n.pending, id)
		}
		n.mu.Unlock()
	}()
	m := Message{From: from, To: to, Type: TypeObject, ID: id, Data: data}
	// mbn.c counts the first pass without resending. Its limit of 15
	// gives the initial transmission and 14 repeats with the same ID.
	for range 15 {
		if err := c.send(ctx, m); err != nil && ctx.Err() == nil {
			return Value{}, err
		}
		select {
		case <-ctx.Done():
		case <-c.done:
		case <-time.After(time.Second):
			continue
		}
		switch err := context.Cause(ctx); {
		case err == nil:
			return Value{}, net.ErrClosed
		case !errors.Is(err, errReplied): // a reply counts even if the link is gone now
			return Value{}, err
		case r.reply.Type == Error:
			return Value{}, fmt.Errorf("mambanet: node %d object %d: %s", to, o.Number, r.reply.Text())
		}
		return r.reply, nil
	}
	return Value{}, fmt.Errorf("%w from node %d for object %d", ErrNoReply, to, o.Number)
}

// GetInfo reads a custom object's description and ranges.
func (n *Node) GetInfo(ctx context.Context, to uint32, number uint16) (Object, error) {
	v, err := n.request(ctx, to, ObjectMessage{Number: number, Action: GetInfo}, InfoResponse)
	if err != nil {
		return Object{}, err
	}
	return ParseObjectInfo(v)
}

// GetSensor reads a remote sensor.
func (n *Node) GetSensor(ctx context.Context, to uint32, number uint16) (Value, error) {
	return n.request(ctx, to, ObjectMessage{Number: number, Action: GetSensor}, SensorResponse)
}

// GetActuator reads a remote actuator.
func (n *Node) GetActuator(ctx context.Context, to uint32, number uint16) (Value, error) {
	return n.request(ctx, to, ObjectMessage{Number: number, Action: GetActuator}, ActuatorResponse)
}

// SetActuator writes a remote actuator and returns its acknowledgement. It refuses
// the clock, object 17: libmbn never acknowledges that, and repeating the message
// would set the clock back. Use [Conn.Send] for it.
func (n *Node) SetActuator(ctx context.Context, to uint32, number uint16, v Value) (Value, error) {
	if v.Type == Error || v.Type == Info || number == 17 {
		return Value{}, fmt.Errorf("mambanet: object %d cannot be set to this value", number)
	}
	return n.request(ctx, to, ObjectMessage{number, SetActuator, v}, ActuatorResponse)
}

// GetFrequency reads the reporting frequency of a remote object.
func (n *Node) GetFrequency(ctx context.Context, to uint32, number uint16) (byte, error) {
	v, err := n.request(ctx, to, ObjectMessage{Number: number, Action: GetFrequency}, FrequencyResponse)
	if err != nil {
		return 0, err
	}
	if len(v.Data) != 1 || v.Data[0] > 7 {
		return 0, errors.New("mambanet: invalid frequency response")
	}
	return v.Data[0], nil
}

// SetFrequency changes the reporting frequency of a remote object. It does not look
// at the frequency in the acknowledgement: libmbn puts a random number there.
func (n *Node) SetFrequency(ctx context.Context, to uint32, number uint16, f byte) error {
	if f > 7 {
		return fmt.Errorf("mambanet: invalid frequency %d", f)
	}
	_, err := n.request(ctx, to, ObjectMessage{number, SetFrequency, StateValue(uint32(f), 1)}, FrequencyResponse)
	return err
}

// GetEngine reads the node's default engine address from actuator 14.
func (n *Node) GetEngine(ctx context.Context, to uint32) (uint32, error) {
	return engineReply(n.GetActuator(ctx, to, 14))
}

// SetEngine sets the node's default engine address. Zero selects broadcast.
func (n *Node) SetEngine(ctx context.Context, to, engine uint32) (uint32, error) {
	if engine >= Broadcast {
		return 0, errors.New("mambanet: invalid engine address")
	}
	return engineReply(n.SetActuator(ctx, to, 14, UintValue(engine, 4)))
}

func engineReply(v Value, err error) (uint32, error) {
	if err != nil {
		return 0, err
	}
	if v.Type != Uint || len(v.Data) != 4 || v.bits() >= Broadcast {
		return 0, errors.New("mambanet: invalid engine response")
	}
	return v.bits(), nil
}
