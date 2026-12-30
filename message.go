// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import "errors"

// Broadcast is the address that reaches every node.
const Broadcast uint32 = 0x10000000

// MessageType tells what the data of a message is.
type MessageType uint16

// The message types of the protocol.
const (
	TypeAddress MessageType = 0 // an AddressMessage
	TypeObject  MessageType = 1 // an ObjectMessage
)

// Limits of one message.
const (
	MaxData  = 98  // bytes of data in a message
	maxFrame = 128 // bytes on the wire
	overhead = 16  // bytes on the wire around the data
)

// Message is one message between nodes. On the wire every byte except the first
// and the last has 7 bits; Data is the unpacked 8-bit data.
type Message struct {
	To   uint32 // 29 bits: an address or Broadcast
	From uint32 // 28 bits
	ID   uint32 // 21 bits; the receiver acknowledges every message with an ID other than 0
	Type MessageType
	Ack  bool // this message acknowledges the message with the same ID
	Data []byte
}

// MarshalBinary returns the message as it goes over the wire.
func (m Message) MarshalBinary() ([]byte, error) {
	if m.To > 0x1fffffff || m.From > 0xfffffff || m.ID > 0x1fffff || m.Type > 0x3fff || len(m.Data) > MaxData {
		return nil, errors.New("mambanet: message field out of range")
	}
	b := make([]byte, 15, maxFrame)
	b[0] = 0x80 | byte(m.To>>28)
	if m.Ack {
		b[0] |= 2
	}
	put7(b[1:5], m.To)
	put7(b[5:9], m.From)
	put7(b[9:12], m.ID)
	put7(b[12:14], uint32(m.Type))
	var acc uint32
	var bits uint
	for _, v := range m.Data {
		acc |= uint32(v) << bits
		bits += 8
		for bits >= 7 {
			b = append(b, byte(acc&127))
			acc >>= 7
			bits -= 7
		}
	}
	if bits > 0 {
		b = append(b, byte(acc&127))
	}
	b[14] = byte(len(b) - 15)
	return append(b, 0xff), nil
}

// ParseMessage reads exactly one message.
func ParseMessage(b []byte) (Message, error) {
	if len(b) < overhead || len(b) > maxFrame || b[0]&0xfc != 0x80 || b[len(b)-1] != 0xff || int(b[14])+overhead != len(b) {
		return Message{}, errors.New("mambanet: invalid message")
	}
	for _, v := range b[1 : len(b)-1] {
		if v > 127 {
			return Message{}, errors.New("mambanet: byte with more than 7 bits inside a message")
		}
	}
	m := Message{
		To:   uint32(b[0]&1)<<28 | get7(b[1:5]),
		From: get7(b[5:9]),
		ID:   get7(b[9:12]),
		Type: MessageType(get7(b[12:14])),
		Ack:  b[0]&2 != 0,
	}
	var acc uint32
	var bits uint
	for _, v := range b[15 : len(b)-1] {
		acc |= uint32(v) << bits
		bits += 7
		if bits >= 8 {
			m.Data = append(m.Data, byte(acc))
			acc >>= 8
			bits -= 8
		}
	}
	// Bits that are left over must be padding, otherwise data would be lost.
	if acc != 0 || (len(m.Data)*8+6)/7 != int(b[14]) {
		return Message{}, errors.New("mambanet: invalid 7-bit packing")
	}
	return m, nil
}

// put7 fills b with v, 7 bits per byte, high bits first.
func put7(b []byte, v uint32) {
	for i := len(b) - 1; i >= 0; i-- {
		b[i] = byte(v & 127)
		v >>= 7
	}
}

func get7(b []byte) uint32 {
	var v uint32
	for _, x := range b {
		v = v<<7 | uint32(x)
	}
	return v
}

// Decoder finds the messages in a stream of bytes. It skips what is damaged and
// goes on at the next start byte. The zero value is ready for use. Use one Decoder
// per stream; with UDP every datagram is a stream of its own.
type Decoder struct{ buf []byte }

// Feed adds data and returns the messages that are complete now.
func (d *Decoder) Feed(data []byte) []Message {
	var out []Message
	for _, b := range data {
		if b >= 0x80 && b != 0xff {
			d.buf = append(d.buf[:0], b)
			continue
		}
		if len(d.buf) == 0 {
			continue
		}
		d.buf = append(d.buf, b)
		if b == 0xff {
			if m, err := ParseMessage(d.buf); err == nil {
				out = append(out, m)
			}
		}
		if b == 0xff || len(d.buf) >= maxFrame {
			d.buf = d.buf[:0]
		}
	}
	return out
}

// validate checks the payload before sending or forwarding it. The raw
// codec stays usable for examining damaged captures. The limits in object
// information are left to ParseObjectInfo, which tells the asker what is wrong.
func (m Message) validate() error {
	switch m.Type {
	case TypeAddress:
		a, err := ParseAddress(m.Data)
		if err != nil || !a.usable() {
			return errors.New("mambanet: invalid address message")
		}
	case TypeObject:
		_, err := ParseObject(m.Data)
		return err
	}
	return nil
}
