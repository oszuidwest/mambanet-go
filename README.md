# mambanet-go

[![CI](https://github.com/oszuidwest/mambanet-go/actions/workflows/ci.yml/badge.svg)](https://github.com/oszuidwest/mambanet-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/oszuidwest/mambanet-go.svg)](https://pkg.go.dev/github.com/oszuidwest/mambanet-go)

MambaNet in pure Go. No dependencies.

MambaNet is an open protocol by D&R to control studio equipment. Buttons, faders, displays, machines and programs of different makers can work together on one network. They find each other, can be asked what they have to offer, and tell each other what changes. D&R described it in 2008 in a [white paper](http://www.mambanet.org/MambaNet%20-%20Whitepaper%20-%20IBC2008.pdf). Its own Axum mixing console is built on it.

With this package a Go program can join a MambaNet network as a device of its own.

## Install

```sh
go get github.com/oszuidwest/mambanet-go
```

## Use

A device is a `Node` with objects. The sensor of an object is a value that goes to the network, such as a pressed button. The actuator is a value that comes from the network, such as the lamp in that button. An engine on the network decides what each object does. In an Axum you set that up in its web interface.

```go
button := &mambanet.Node{
	Identity: mambanet.Identity{Manufacturer: 0x7FFF, Product: 1, Unique: 1},
	Name:     "Button",
	Firmware: 1,
	Objects: []mambanet.Object{{
		Description: "Button",
		Frequency:   1,
		Sensor:      mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
		Actuator:    mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
	}},
	OnActuator: func(number uint16, v mambanet.Value) {
		fmt.Printf("object %d is set to %v\n", number, v.Data)
	},
}

conn, err := mambanet.Dial(ctx, "192.0.2.10", mambanet.LocalPort)
if err != nil {
	log.Fatal(err)
}
defer conn.Close()
go func() { log.Println(conn.Run(ctx, nil, button)) }()
```

`Run` asks for an address, keeps it and answers questions about the node. It returns when the connection fails; wait a moment and call it again.

Call this with 1 when someone presses the button and with 0 when they let go:

```go
func operate(state uint32) error {
	m, err := button.SensorMessage(mambanet.FirstObject, mambanet.StateValue(state, 1))
	if err != nil {
		return err // mambanet.ErrNoAddress until the node has been given an address
	}
	return conn.Send(m)
}
```

MambaNet can run over Ethernet, TCP, UDP, CAN and serial lines. `Conn` only does UDP, but a `Node` works over anything: send what `Tick` and `Handle` return, and give the bytes that come in to a `Decoder`.

You can also use the wire format without a node, for example to read a network capture: see `ParseMessage`, `ParseAddress`, `ParseObject` and `ParseObjectInfo`.

## Before you connect to an Axum

> [!WARNING]
> An Axum is usually on air. Try your program outside broadcast hours first.

The source code of the Axum that we have was last changed in 2013, and it does not forgive much. This is what we found in it and in tests with the original programs:

- **Use a fixed local port.** The gateway in the console has 999 places for addresses and ports that send it something. It does not free a place where no node got an address, and it crashes when there is none left. `mambanet.LocalPort` is meant for this. Give every program on the same computer its own fixed port.
- **Do not use TCP.** When a TCP client disappeared without a proper goodbye, the gateway often crashed in our tests, and we found nothing in the console that starts it again. This package only does UDP.
- **Send whole messages.** Half a message in a datagram damages the next message of another client. `Conn.Send` puts every message in a datagram of its own.
- **Every node leaves a trace.** The console stores each node it has ever seen in its database, and counts its requests for an address.
- **Change `Firmware` when you change `Objects`.** The console stores the description of the objects once for each combination of manufacturer, product and firmware version, and goes on with the old one otherwise.
- **Do not use manufacturer 0xFFFF.** D&R hands out the manufacturer numbers, and its manual says that a station can use 0xFFFF for its own devices. In our tests that did not work: such a device got an address, but the engine never gave it a function, because its database query fails on numbers above 0x7FFF. The same goes for product numbers. 0x7FFF worked, but it is not reserved for this.
- **Give every device its own identity.** Two nodes with the same identity fight over one address.
- **Release what you press.** A button that switches something on and off also works as a momentary button: when the release comes 750 ms or more after the press, the engine switches back. A release that comes too late therefore undoes the press.

UDP must be enabled in the web interface of the console, under IP/Clock configuration.

## How it was tested

The tests compare our messages with those of D&R's own library, libmbn 1.10. We also ran the package against the original gateway, address server, learner and engine of the Axum in a container: a node gets its address, its objects end up in the database, and the engine sets their values. It has not been used on a real console or with equipment of other makers yet.

## Differences from libmbn

- Only UDP is built in: no TCP, raw Ethernet or Unix sockets.
- A node asks for an address every 6 seconds instead of every second. The address server of the Axum ignores faster requests anyway.
- A node does not tell the value of a sensor when asked. libmbn answers with 0 if nothing has happened yet, and the engine of the Axum can take that as an operation.
- Messages are not repeated when an acknowledgement stays away.
- Negative numbers of 3 bytes are written correctly. libmbn only writes the first byte.
- `Object.Frequency` is passed on, but keeping to it is up to your program.

## License

[GPL-2.0](LICENSE), version 2 only. This package is based on libmbn and the Axum programs, copyright 2009 D&R Electronica Weesp B.V., whose source files carry that license. We used the copies that Radio Helsinki in Graz keeps on GitHub: [mbn-lib](https://github.com/radio-helsinki-graz/mbn-lib) and [axum-processes](https://github.com/radio-helsinki-graz/axum-processes). If you give others a program that contains this package, the GPL applies to that program too.

This is not a product of D&R. Axum and MambaNet are names of D&R.
