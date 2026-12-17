# dbus

A D-Bus client for Foundation. It uses a Unix socket and passes file descriptors through SCM_RIGHTS.

- `Connect` opens a bus socket, authenticates with `EXTERNAL`, negotiates descriptor passing, and says `Hello`.
- `ConnectAddress` tries an address list with filesystem or abstract Unix sockets.
- `Message.AddDescriptor` attaches a copy of an open descriptor. Its zero-based index goes in an `h` argument.
  `Message.TakeDescriptor` transfers ownership of a received descriptor to the caller.
- `Send`, `Receive`, and `Call` exchange messages on a connection; `Message.Copy` keeps one
  past the buffer it was read into.
- `Split` turns a connection into an `Inbound` half for `ReceiveOn`, an `Outbound` half for
  `SendOn`, and a `Control` whose `Abort` makes a task waiting on either half return. Dropping
  the outbound half closes the sending direction, which the bus treats as a disconnect.
- `SessionBusPath` reads the Unix socket of the session bus from `DBUS_SESSION_BUS_ADDRESS`.
- `RequestName`, `ConnectionUser`, and `NewAddMatch` cover the bus calls a service needs first.
- `NewReturnFor` and `NewFailureFor` answer a call by its serial and sender after the call itself
  was handed to another task.
- `Encoder`, `Decoder`, and `SignatureCursor` marshal message bodies by signature.
- `EncodeValue` and `DecodeValue` carry a `gvariant.Variant` of any type D-Bus has;
  `EncodeArguments` and `DecodeArguments` treat a whole body as one tuple, as GDBus does.
- `ValidObjectPath`, `ValidInterface`, and `ValidMember` check names by the rules of the
  protocol.

## Use

```
dependency dbus ^0.1.7 registry foundation
```

```foundation
import dbus

task serve() i32 {
    const connecting = spawn dbus.Connect(dbus.SystemBusPath())
    const connected = $connecting.wait()
    const connection = connected else {
        return 1
    }
    const requesting = spawn dbus.RequestName($connection, "org.example.Service", dbus.DoNotQueue())
    const outcome = $requesting.wait()
    const dbus.Outcome { Connection Value } = outcome
    discard Connection
    const reply = Value else {
        return 1
    }
    match reply {
        PrimaryOwner: 0
        _: 1
    }
}
```

Every task that takes a connection hands it back in its `Outcome`, together with the value or the
error, so one owner holds the socket at a time.

## Limits

Messages are little-endian on the way out and either order on the way in. Authentication uses
`EXTERNAL`. A message is at most `MaxMessage()` bytes.

## Develop

```sh
foundationc package resolve .
foundationc test .
foundationc lint .
```

The package follows the strict profile of the Foundation Code Standard.

## License

MIT OR Apache-2.0.
