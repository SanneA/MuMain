// <copyright file="IClientTransport.cs" company="MUnique">
// Licensed under the MIT License. See LICENSE file in the project root for full license information.
// </copyright>

namespace MUnique.Client.Library;

using System;
using System.IO.Pipelines;

/// <summary>
/// A deferred byte-stream transport which can be written to before it opens.
/// </summary>
internal interface IClientTransport : IDuplexPipe, IDisposable
{
    /// <summary>
    /// Starts connecting in the background and returns at once.
    /// </summary>
    /// <param name="host">The host name or address.</param>
    /// <param name="port">The port.</param>
    /// <param name="relay">The WebSocket relay address, or null for a direct connection.</param>
    /// <param name="timeout">How long the whole connect may take.</param>
    /// <param name="onOpened">Called once the transport is open.</param>
    /// <param name="onFailed">Called when it could not open.</param>
    void Start(string host, int port, string? relay, TimeSpan timeout, Action onOpened, Action<Exception> onFailed);
}
