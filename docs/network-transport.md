# Network transport: TCP and KCP

The client talks to the game server over TCP by default. An optional KCP transport is available behind a
configuration setting; it is experimental and always falls back to TCP when the KCP endpoint does not answer.

## Choosing the transport

In `config.ini`, section `CONNECTION SETTINGS`:

```ini
Transport=Tcp
```

| Value | Meaning |
| --- | --- |
| `Tcp` (default) | Plain TCP, or the WebSocket relay when `Relay` is set. |
| `Kcp` | KCP over UDP for the game-server connection. The connect and chat servers stay on TCP. If KCP does not open within 2 seconds, the client opens the same host and port over TCP instead. |

KCP is not used together with `Relay`; a relayed connection stays on TCP. The setting is read from the user's
`config.ini`, next to the normal connection settings.

## Running the KCP gateway

Until OpenMU has a native KCP listener, use the gateway in [`tools/KcpGateway`](../tools/KcpGateway):

```powershell
dotnet run --project tools/KcpGateway -- --listen-port 45901 --target-host 127.0.0.1 --target-port 45901
```

- Run it on the game-server host, next to the normal TCP game server.
- `--listen-port` is the UDP port the client connects to. It can be the same number as the game server's TCP
  port, because UDP and TCP are separate.
- `--target-host`/`--target-port` point at the normal TCP game server. A loopback target is fine when the
  gateway runs on the same host.
- Open the UDP port in the firewall in addition to the TCP port.

Client and server keep the normal MU packet encryption and framing; the gateway only changes how the bytes
travel.

The gateway is a pilot, not the final server design:

- The game server sees every player as the gateway's IP address, so per-IP bans and logs lose the real player
  address.
- It has no authentication or rate limiting; only expose it on a trusted network or behind the game server's
  usual protections.
- A native OpenMU listener can replace it later; the client only needs the handshake below.

## KCP handshake and stream

The client sends the six bytes `MUKCP` followed by version byte `1`, then waits for the same six bytes before
the MU encrypted stream starts. A server or gateway must echo them after it has a working upstream connection.
The KCP conversation is in stream mode with a 1200-byte MTU, so the existing packet parser reads the same byte
stream as TCP.

The current client uses KCP conversation id `1`. That is enough for the single game-server connection; a native
server should still key sessions by remote endpoint and use its own id allocation if it multiplexes one UDP
socket.

## Limitations

- KCP uses more bandwidth than TCP and is only worth it on lossy or high-latency links.
- UDP may be blocked by a player's network; the TCP fallback covers that case.
- The 2-second handshake timeout adds that delay before the fallback on a KCP-enabled client when no gateway is
  running.
- The native server-side listener is not part of this repository yet.
