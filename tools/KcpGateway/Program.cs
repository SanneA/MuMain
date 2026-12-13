using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using KcpSharp;

namespace MuKcpGateway;

/// <summary>
/// A small UDP/KCP to TCP gateway for the MuMain client's opt-in KCP transport.
/// Run it on the game server host and point the client at the same host and port:
/// UDP is handled by the gateway, TCP remains the normal game-server transport.
/// </summary>
internal static class Program
{
    private static readonly byte[] Handshake = { (byte)'M', (byte)'U', (byte)'K', (byte)'C', (byte)'P', 1 };

    public static async Task<int> Main(string[] args)
    {
        var options = GatewayOptions.Parse(args);
        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, eventArgs) =>
        {
            eventArgs.Cancel = true;
            cts.Cancel();
        };

        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        socket.Bind(new IPEndPoint(IPAddress.Any, options.ListenPort));
        Console.WriteLine($"KCP gateway listening on udp/{options.ListenPort}, forwarding tcp/{options.TargetHost}:{options.TargetPort}");

        var remotes = new ConcurrentDictionary<IPEndPoint, RemoteClient>();
        var buffer = new byte[2048];
        var token = cts.Token;
        try
        {
            while (!token.IsCancellationRequested)
            {
                var result = await socket.ReceiveFromAsync(buffer, SocketFlags.None, new IPEndPoint(IPAddress.Any, 0), token);
                var packet = buffer.AsSpan(0, result.ReceivedBytes).ToArray();
                var remote = (IPEndPoint)result.RemoteEndPoint;
                var client = remotes.GetOrAdd(remote, endpoint => new RemoteClient(socket, endpoint, options, token));
                await client.InputAsync(packet, token);
            }
        }
        catch (OperationCanceledException)
        {
        }

        foreach (var client in remotes.Values)
        {
            client.Dispose();
        }

        return 0;
    }

    private sealed class RemoteClient : IDisposable
    {
        private readonly Socket _socket;
        private readonly IPEndPoint _remote;
        private readonly GatewayOptions _options;
        private readonly CancellationToken _token;
        private readonly KcpMultiplexConnection<object> _connection;
        private readonly ConcurrentDictionary<int, Session> _sessions = new();
        private int _disposed;

        public RemoteClient(Socket socket, IPEndPoint remote, GatewayOptions options, CancellationToken token)
        {
            _socket = socket;
            _remote = remote;
            _options = options;
            _token = token;
            _connection = new KcpMultiplexConnection<object>(new UdpTransport(socket, remote));
        }

        public async ValueTask InputAsync(ReadOnlyMemory<byte> packet, CancellationToken token)
        {
            if (packet.Length < 4)
            {
                return;
            }

            var conversationId = BinaryPrimitives.ReadInt32LittleEndian(packet.Span);
            if (conversationId > 0 && !_sessions.ContainsKey(conversationId))
            {
                var conversation = _connection.CreateConversation(conversationId, new KcpConversationOptions
                {
                    StreamMode = true,
                    Mtu = 1200,
                    UpdateInterval = 10,
                    NoDelay = true,
                    FastResend = 2,
                    SendWindow = 128,
                    ReceiveWindow = 128,
                });
                var session = new Session(conversation, _options, token);
                if (_sessions.TryAdd(conversationId, session))
                {
                    _ = session.RunAsync(conversationId, _sessions);
                }
                else
                {
                    conversation.Dispose();
                }
            }

            await _connection.InputPakcetAsync(packet, token);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            foreach (var session in _sessions.Values)
            {
                session.Dispose();
            }

            _sessions.Clear();
            _connection.Dispose();
        }
    }

    private sealed class Session : IDisposable
    {
        private readonly KcpConversation _conversation;
        private readonly KcpStream _stream;
        private readonly GatewayOptions _options;
        private readonly CancellationToken _token;
        private int _disposed;

        public Session(KcpConversation conversation, GatewayOptions options, CancellationToken token)
        {
            _conversation = conversation;
            _stream = new KcpStream(conversation, ownsConversation: true);
            _options = options;
            _token = token;
        }

        public async Task RunAsync(int conversationId, ConcurrentDictionary<int, Session> sessions)
        {
            try
            {
                using var tcp = new TcpClient();
                var handshake = new byte[Handshake.Length];
                if (!await ReadExactAsync(_stream, handshake, _token).ConfigureAwait(false) ||
                    !handshake.AsSpan().SequenceEqual(Handshake))
                {
                    return;
                }

                await tcp.ConnectAsync(_options.TargetHost, _options.TargetPort, _token).ConfigureAwait(false);
                await _stream.WriteAsync(Handshake, _token).ConfigureAwait(false);
                await _stream.FlushAsync(_token).ConfigureAwait(false);

                await using var network = tcp.GetStream();
                var toTcp = CopyAsync(_stream, network, _token);
                var toKcp = CopyAsync(network, _stream, _token);
                await Task.WhenAny(toTcp, toKcp).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                Console.WriteLine($"session {conversationId} closed: {exception.Message}");
            }
            finally
            {
                sessions.TryRemove(conversationId, out _);
                Dispose();
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            _stream.Dispose();
        }

        private static async Task<bool> ReadExactAsync(Stream stream, byte[] buffer, CancellationToken token)
        {
            var read = 0;
            while (read < buffer.Length)
            {
                var count = await stream.ReadAsync(buffer.AsMemory(read), token).ConfigureAwait(false);
                if (count == 0)
                {
                    return false;
                }

                read += count;
            }

            return true;
        }

        private static async Task CopyAsync(Stream source, Stream destination, CancellationToken token)
        {
            var buffer = new byte[8192];
            while (!token.IsCancellationRequested)
            {
                var count = await source.ReadAsync(buffer, token).ConfigureAwait(false);
                if (count == 0)
                {
                    break;
                }

                await destination.WriteAsync(buffer.AsMemory(0, count), token).ConfigureAwait(false);
                await destination.FlushAsync(token).ConfigureAwait(false);
            }
        }
    }

    private sealed class UdpTransport : IKcpTransport
    {
        private readonly Socket _socket;
        private readonly EndPoint _remote;

        public UdpTransport(Socket socket, EndPoint remote)
        {
            _socket = socket;
            _remote = remote;
        }

        public async ValueTask SendPacketAsync(Memory<byte> packet, CancellationToken cancellationToken)
        {
            await _socket.SendToAsync(packet, SocketFlags.None, _remote, cancellationToken).ConfigureAwait(false);
        }

        public void SetTransportClosed()
        {
        }
    }

    private sealed record GatewayOptions(int ListenPort, string TargetHost, int TargetPort)
    {
        public static GatewayOptions Parse(string[] args)
        {
            var listen = 45901;
            var targetHost = "127.0.0.1";
            var targetPort = 45901;
            for (var i = 0; i < args.Length; i++)
            {
                switch (args[i])
                {
                    case "--listen-port" when i + 1 < args.Length:
                        listen = int.Parse(args[++i]);
                        break;
                    case "--target-host" when i + 1 < args.Length:
                        targetHost = args[++i];
                        break;
                    case "--target-port" when i + 1 < args.Length:
                        targetPort = int.Parse(args[++i]);
                        break;
                }
            }

            return new GatewayOptions(listen, targetHost, targetPort);
        }
    }
}
