# KCP gateway

A pilot UDP/KCP to TCP gateway for the client's optional KCP transport. It lets an existing TCP OpenMU game
server accept KCP clients without server-side changes. See [`docs/network-transport.md`](../../docs/network-transport.md)
for the client setting, handshake and current limitations.

## Run

```powershell
dotnet run --project tools/KcpGateway -- --listen-port 45901 --target-host 127.0.0.1 --target-port 45901
```

Arguments:

| Argument | Default | Meaning |
| --- | --- | --- |
| `--listen-port` | `45901` | UDP port the client connects to. |
| `--target-host` | `127.0.0.1` | TCP game-server host. |
| `--target-port` | `45901` | TCP game-server port. |

The gateway must be reachable on the client's UDP port. Run it on the game-server host, or point
`--target-host` at the game server and give clients the gateway's address.

## Pilot only

The game server sees the gateway's address for every player. Do not use this as the final deployment without
a native server listener; it has no authentication or rate limiting.
