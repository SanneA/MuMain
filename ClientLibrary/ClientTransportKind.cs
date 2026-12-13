// <copyright file="ClientTransportKind.cs" company="MUnique">
// Licensed under the MIT License. See LICENSE file in the project root for full license information.
// </copyright>

namespace MUnique.Client.Library;

/// <summary>
/// The transport the client connection is carried over.
/// </summary>
internal enum ClientTransportKind : byte
{
    /// <summary>Stream over TCP, optionally through the WebSocket relay.</summary>
    Tcp = 0,

    /// <summary>Reliable UDP through KCP, falling back to TCP when no KCP endpoint answers.</summary>
    Kcp = 1,
}
