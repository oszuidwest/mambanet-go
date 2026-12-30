// SPDX-License-Identifier: GPL-2.0-only

// Package mambanet implements MambaNet, an open protocol by D&R to control studio
// equipment.
//
// Everything on a MambaNet network is a [Node]: a piece of equipment, a part of it or
// a program. A node has objects, such as a button, a fader or a display. The sensor of
// an object is a value that goes to the network, its actuator a value that comes from
// the network. An address server gives the nodes their addresses, and an engine links
// their objects to each other or to functions. The D&R Axum mixing console has both.
//
// A Node does not depend on how its messages travel. [Conn] keeps nodes on a network
// over UDP. For anything else, send what Node.Tick and Node.Handle return yourself, and
// use [Decoder] to find the messages in the bytes that come in.
package mambanet
