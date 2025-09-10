using System;
using System.Threading.Tasks;
using Grpc.Net.Client;
using GrpcChat; // generated from proto

class Program {
  static async Task Main(string[] args) {
    // Allow HTTP/2 without TLS for local dev
    AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);

    using var channel = GrpcChannel.ForAddress("http://localhost:50051");
    var client = new ChatService.ChatServiceClient(channel);
    using var call = client.Chat();

    // Reader task
    var readTask = Task.Run(async () => {
    while (await call.ResponseStream.MoveNext(System.Threading.CancellationToken.None)) {
        var msg = call.ResponseStream.Current;
        Console.WriteLine($"{msg.User}: {msg.Text} [{DateTimeOffset.FromUnixTimeSeconds(msg.Ts)}]");
    }
    });


    Console.Write("Your name: ");
    var name = Console.ReadLine();

    Console.WriteLine("Type messages. Empty line to exit.");
    while (true) {
      var line = Console.ReadLine();
      if (string.IsNullOrEmpty(line)) break;
      await call.RequestStream.WriteAsync(new ChatMessage { User = name, Text = line });
    }

    await call.RequestStream.CompleteAsync();
    await readTask;
  }
}
