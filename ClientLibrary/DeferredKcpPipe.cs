// <copyright file="DeferredKcpPipe.cs" company="MUnique">
// Licensed under the MIT License. See LICENSE file in the project root for full license information.
// </copyright>

namespace MUnique.Client.Library;

using System;
using System.Buffers;
using System.IO;
using System.IO.Pipelines;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using KcpSharp;

/// <summary>
/// A KCP connection over UDP, with a TCP fallback when the KCP endpoint does not answer.
/// The server side is not part of this client library yet: a KCP server has to echo the
/// <see cref="Handshake"/> bytes before the connection is considered open.
/// </summary>
internal sealed class DeferredKcpPipe : IClientTransport, IDisposable
{
    private const int Mtu = 1200;
    private const int ConversationId = 1;
    private const int StreamBufferSize = 8192;
    private const int UpdateIntervalMilliseconds = 10;
    private const int FastResend = 2;
    private const int SendWindow = 128;
    private const int ReceiveWindow = 128;

    private static readonly byte[] Handshake = { (byte)'M', (byte)'U', (byte)'K', (byte)'C', (byte)'P', 1 };
    private static readonly TimeSpan HandshakeTimeout = TimeSpan.FromSeconds(2);

    private readonly Pipe _input = new(new PipeOptions(useSynchronizationContext: false));
    private readonly Pipe _output = new(new PipeOptions(useSynchronizationContext: false));
    private readonly CancellationTokenSource _cancel = new();
    private int _disposed;

    /// <inheritdoc />
    public PipeReader Input => this._input.Reader;

    /// <inheritdoc />
    public PipeWriter Output => this._output.Writer;

    /// <inheritdoc />
    public void Start(string host, int port, string? relay, TimeSpan timeout, Action onOpened, Action<Exception> onFailed)
    {
        if (relay is not null)
        {
            onFailed(new NotSupportedException("KCP does not go through the WebSocket relay."));
            return;
        }

        _ = Task.Run(() => this.RunAsync(host, port, timeout, onOpened, onFailed));
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref this._disposed, 1) != 0)
        {
            return;
        }

        this._cancel.Cancel();
    }

    private async Task RunAsync(string host, int port, TimeSpan timeout, Action onOpened, Action<Exception> onFailed)
    {
        try
        {
            var address = (await Dns.GetHostAddressesAsync(host, this._cancel.Token).ConfigureAwait(false))
                .FirstOrDefault(a => a.AddressFamily is AddressFamily.InterNetwork or AddressFamily.InterNetworkV6)
                ?? throw new SocketException((int)SocketError.HostNotFound);
            var endpoint = new IPEndPoint(address, port);

            using var socket = new Socket(address.AddressFamily, SocketType.Dgram, ProtocolType.Udp);
            await socket.ConnectAsync(endpoint, this._cancel.Token).ConfigureAwait(false);

            var options = new KcpConversationOptions
            {
                StreamMode = true,
                Mtu = Mtu,
                UpdateInterval = UpdateIntervalMilliseconds,
                NoDelay = true,
                FastResend = FastResend,
                SendWindow = SendWindow,
                ReceiveWindow = ReceiveWindow,
            };
            using var transport = KcpSocketTransport.CreateConversation(socket, endpoint, ConversationId, options);
            transport.Start();

            using var stream = new KcpStream(transport.Connection, ownsConversation: true);
            using (var handshakeCancel = CancellationTokenSource.CreateLinkedTokenSource(this._cancel.Token))
            {
                handshakeCancel.CancelAfter(HandshakeTimeout);
                await stream.WriteAsync(Handshake, handshakeCancel.Token).ConfigureAwait(false);
                await stream.FlushAsync(handshakeCancel.Token).ConfigureAwait(false);

                var response = new byte[Handshake.Length];
                var read = 0;
                while (read < response.Length)
                {
                    var count = await stream.ReadAsync(response.AsMemory(read), handshakeCancel.Token).ConfigureAwait(false);
                    if (count == 0 || !response.AsSpan(0, read + count).SequenceEqual(Handshake))
                    {
                        throw new InvalidDataException("The KCP endpoint did not answer the KCP handshake.");
                    }

                    read += count;
                }
            }

            if (this._cancel.IsCancellationRequested)
            {
                return;
            }

            onOpened();
            using var deadline = this._cancel.Token.Register(socket.Dispose);
            var receiving = this.ReceiveAsync(stream);
            await this.SendAsync(stream).ConfigureAwait(false);
            await receiving.ConfigureAwait(false);
        }
        catch (Exception ex) when (!this._cancel.IsCancellationRequested)
        {
            ManagedLog.Write(ManagedLog.Level.Warning, $"NET: KCP unavailable, falling back to TCP: {ConnectFailure.Describe(ex)}");
            await this.RunTcpFallbackAsync(host, port, timeout, onOpened, onFailed).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await this.FailAsync(ex, onFailed).ConfigureAwait(false);
        }
    }

    private async Task RunTcpFallbackAsync(string host, int port, TimeSpan timeout, Action onOpened, Action<Exception> onFailed)
    {
        try
        {
            using var client = new TcpClient();
            using var timeoutCancel = CancellationTokenSource.CreateLinkedTokenSource(this._cancel.Token);
            timeoutCancel.CancelAfter(timeout);
            await client.ConnectAsync(host, port, timeoutCancel.Token).ConfigureAwait(false);
            if (this._cancel.IsCancellationRequested)
            {
                return;
            }

            onOpened();
            using var stream = client.GetStream();
            var receiving = this.ReceiveAsync(stream);
            await this.SendAsync(stream).ConfigureAwait(false);
            await receiving.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await this.FailAsync(ex, onFailed).ConfigureAwait(false);
        }
    }

    private async Task ReceiveAsync(Stream stream)
    {
        try
        {
            while (true)
            {
                var memory = this._input.Writer.GetMemory(StreamBufferSize);
                var count = await stream.ReadAsync(memory, this._cancel.Token).ConfigureAwait(false);
                if (count == 0)
                {
                    break;
                }

                this._input.Writer.Advance(count);
                var result = await this._input.Writer.FlushAsync(this._cancel.Token).ConfigureAwait(false);
                if (result.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            await this._input.Writer.CompleteAsync(ex).ConfigureAwait(false);
            return;
        }

        await this._input.Writer.CompleteAsync().ConfigureAwait(false);
    }

    private async Task SendAsync(Stream stream)
    {
        try
        {
            await this._output.Reader.CopyToAsync(stream, this._cancel.Token).ConfigureAwait(false);
            await stream.FlushAsync(this._cancel.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await this._output.Reader.CompleteAsync(ex).ConfigureAwait(false);
            return;
        }

        await this._output.Reader.CompleteAsync().ConfigureAwait(false);
    }

    private async Task FailAsync(Exception error, Action<Exception> onFailed)
    {
        if (this._cancel.IsCancellationRequested)
        {
            return;
        }

        ManagedLog.Write(ManagedLog.Level.Error, $"NET: KCP connection failed: {ConnectFailure.Describe(error)}");
        await this._output.Reader.CompleteAsync().ConfigureAwait(false);
        await this._input.Writer.CompleteAsync(error).ConfigureAwait(false);
        onFailed(error);
    }
}
