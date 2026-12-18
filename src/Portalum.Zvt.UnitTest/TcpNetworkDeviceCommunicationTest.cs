using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;

namespace Portalum.Zvt.UnitTest
{
    [TestClass]
    public class TcpNetworkDeviceCommunicationTest
    {
        private const int Rounds = 50;
        private const int LinesPerRound = 32;
        private static readonly TimeSpan ReceiveDeadline = TimeSpan.FromSeconds(10);

        /// <summary>
        /// A line that ConnectAsync reports as open stays open. Nager.TcpClient 1.1.1 polled the socket from its constructor on:
        /// a poll that read "not connected" while the connect was still running closed the line after ConnectAsync had returned true.
        /// Each line connects right after its construction, as the services do, so its first poll meets the running connect, and
        /// many lines at once press the scheduler between that read and the close. The byte from the terminal side is the barrier,
        /// not a wait by time: a line receives it only after its receive loop has passed the round that saw the socket before the connect.
        /// </summary>
        [TestMethod]
        public async Task ConnectAsync_ManyLinesAtOnce_EveryLineStaysOpen()
        {
            using var terminal = new TcpListener(IPAddress.Loopback, 0);
            terminal.Start(LinesPerRound);
            var port = ((IPEndPoint)terminal.LocalEndpoint).Port;

            for (var round = 0; round < Rounds; round++)
            {
                var lines = new TcpNetworkDeviceCommunication[LinesPerRound];
                var received = new TaskCompletionSource<bool>[LinesPerRound];
                var accepted = new List<TcpClient>();

                try
                {
                    var connected = await Task.WhenAll(Enumerable.Range(0, LinesPerRound).Select(index => Task.Run(async () =>
                    {
                        var line = new TcpNetworkDeviceCommunication(IPAddress.Loopback.ToString(), port);
                        var dataReceived = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                        line.DataReceived += _ => dataReceived.TrySetResult(true);
                        lines[index] = line;
                        received[index] = dataReceived;

                        return await line.ConnectAsync();
                    })));
                    Assert.IsTrue(connected.All(isConnected => isConnected), $"Round {round}: a connect failed");

                    for (var index = 0; index < LinesPerRound; index++)
                    {
                        accepted.Add(await terminal.AcceptTcpClientAsync());
                    }

                    foreach (var client in accepted)
                    {
                        await client.GetStream().WriteAsync(new byte[] { 0x80 });
                    }

                    for (var index = 0; index < LinesPerRound; index++)
                    {
                        var reached = await Task.WhenAny(received[index].Task, Task.Delay(ReceiveDeadline)) == received[index].Task;
                        Assert.IsTrue(reached, $"Round {round}, line {index}: the byte of the terminal never arrived, the line was closed after the connect");
                        Assert.IsTrue(lines[index].IsConnected, $"Round {round}, line {index}: the line is closed after the connect");
                    }
                }
                finally
                {
                    foreach (var client in accepted)
                    {
                        client.Dispose();
                    }

                    foreach (var line in lines)
                    {
                        line?.Dispose();
                    }
                }
            }
        }
    }
}
