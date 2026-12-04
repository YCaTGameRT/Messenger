using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Messenger.Shared;

internal static class Program
{
    private const int Port = 5000;

    private static async Task<int> Main(string[] args)
    {
        if (args.Length == 0)
        {
            PrintUsage();
            return 1;
        }

        try
        {
            switch (args[0].ToLowerInvariant())
            {
                case "echo-server":
                    await RunEchoServerAsync();
                    break;
                case "echo-client":
                    await RunEchoClientAsync(args.Length >= 2 ? args[1] : "127.0.0.1");
                    break;
                case "chat-server":
                    await RunChatServerAsync();
                    break;
                case "chat-client":
                    if (args.Length < 3)
                    {
                        Console.WriteLine("Использование: dotnet run --project Messenger.App -- chat-client <host> <имя>");
                        return 1;
                    }
                    await RunChatClientAsync(args[1], args[2]);
                    break;
                default:
                    PrintUsage();
                    return 1;
            }
        }
        catch (SocketException ex)
        {
            Console.WriteLine($"Ошибка сети: {ex.Message}");
        }
        catch (IOException ex)
        {
            Console.WriteLine($"Ошибка соединения: {ex.Message}");
        }

        return 0;
    }

    private static void PrintUsage()
    {
        Console.WriteLine("Режимы работы:");
        Console.WriteLine("  echo-server");
        Console.WriteLine("  echo-client [host]");
        Console.WriteLine("  chat-server");
        Console.WriteLine("  chat-client <host> <имя>");
        Console.WriteLine($"Порт: {Port}");
    }

    private static async Task RunEchoServerAsync()
    {
        var listener = new TcpListener(IPAddress.Any, Port);
        listener.Start();
        Console.WriteLine($"Эхо-сервер запущен на порту {Port}. Ctrl+C — остановка.");

        try
        {
            while (true)
            {
                using TcpClient client = await listener.AcceptTcpClientAsync();
                Console.WriteLine($"Подключился: {client.Client.RemoteEndPoint}");

                try
                {
                    using NetworkStream stream = client.GetStream();
                    using var reader = new StreamReader(stream, Encoding.UTF8);
                    using var writer = new StreamWriter(stream, new UTF8Encoding(false))
                    {
                        AutoFlush = true
                    };

                    string? line;
                    while ((line = await reader.ReadLineAsync()) != null)
                        await writer.WriteLineAsync($"echo: {line}");
                }
                catch (IOException ex)
                {
                    Console.WriteLine($"Ошибка клиента: {ex.Message}");
                }
                finally
                {
                    Console.WriteLine($"Клиент отключился: {client.Client.RemoteEndPoint}");
                }
            }
        }
        finally
        {
            listener.Stop();
        }
    }

    private static async Task RunEchoClientAsync(string host)
    {
        using var client = new TcpClient();
        await client.ConnectAsync(host, Port);
        Console.WriteLine($"Подключено к {host}:{Port}. Пустая строка — выход.");

        using NetworkStream stream = client.GetStream();
        using var reader = new StreamReader(stream, Encoding.UTF8);
        using var writer = new StreamWriter(stream, new UTF8Encoding(false))
        {
            AutoFlush = true
        };

        while (true)
        {
            Console.Write("> ");
            string? line = Console.ReadLine();
            if (string.IsNullOrEmpty(line))
                break;

            await writer.WriteLineAsync(line);
            string? response = await reader.ReadLineAsync();
            if (response is null)
            {
                Console.WriteLine("Сервер закрыл соединение.");
                break;
            }
            Console.WriteLine(response);
        }
    }

    private static async Task RunChatServerAsync()
    {
        var clients = new ConcurrentDictionary<string, ChatConnection>(
            StringComparer.OrdinalIgnoreCase);
        var listener = new TcpListener(IPAddress.Any, Port);
        using var shutdown = new CancellationTokenSource();

        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            shutdown.Cancel();
            listener.Stop();
        };

        listener.Start();
        Console.WriteLine($"Чат-сервер запущен на порту {Port}. Ctrl+C — остановка.");

        try
        {
            while (!shutdown.IsCancellationRequested)
            {
                TcpClient tcp;
                try
                {
                    tcp = await listener.AcceptTcpClientAsync(shutdown.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (SocketException) when (shutdown.IsCancellationRequested)
                {
                    break;
                }

                _ = HandleChatClientAsync(tcp, clients);
            }
        }
        catch (ObjectDisposedException) when (shutdown.IsCancellationRequested)
        {

        }
        finally
        {
            listener.Stop();
            foreach (var connection in clients.Values)
                connection.Dispose();
            Console.WriteLine("Чат-сервер остановлен.");
        }
    }

    private static async Task HandleChatClientAsync(
        TcpClient tcp, ConcurrentDictionary<string, ChatConnection> clients)
    {
        string? userName = null;
        ChatConnection? connection = null;
        bool registered = false;

        try
        {
            NetworkStream stream = tcp.GetStream();

            userName = (await FrameIO.ReadFrameAsync(stream))?.Trim();
            if (string.IsNullOrWhiteSpace(userName))
                return;

            connection = new ChatConnection(userName, tcp, stream);

            if (!clients.TryAdd(userName, connection))
            {
                await FrameIO.WriteFrameAsync(stream, "Ошибка: это имя уже занято.");
                return;
            }
            registered = true;

            Console.WriteLine($"{userName} подключился: {tcp.Client.RemoteEndPoint}");
            await BroadcastAsync(clients, $"*** {userName} вошёл в чат ***");

            string? message;
            while ((message = await FrameIO.ReadFrameAsync(stream)) is not null)
            {
                if (message.Equals("/list", StringComparison.OrdinalIgnoreCase))
                {
                    string names = "Участники: " + string.Join(", ", clients.Keys.OrderBy(x => x));
                    await connection.SendAsync(names);
                }
                else if (message.StartsWith("/w ", StringComparison.OrdinalIgnoreCase))
                {
                    await SendPrivateMessageAsync(clients, userName, message[3..]);
                }
                else
                {
                    Console.WriteLine($"{userName}: {message}");
                    await BroadcastAsync(clients, $"{userName}: {message}", userName);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
        {

        }
        finally
        {
            if (registered && userName is not null && connection is not null &&
                clients.TryRemove(userName, out ChatConnection? removed))
            {
                removed.Dispose();
                Console.WriteLine($"{userName} отключился.");
                await BroadcastAsync(clients, $"*** {userName} вышел из чата ***");
            }
            else
            {
                connection?.Dispose();
            }

            tcp.Dispose();
        }
    }

    private static async Task BroadcastAsync(
        ConcurrentDictionary<string, ChatConnection> clients,
        string message, string? exceptName = null)
    {
        var sends = clients.Values
            .Where(c => !string.Equals(c.Name, exceptName, StringComparison.OrdinalIgnoreCase))
            .Select(async c =>
            {
                try { await c.SendAsync(message); }
                catch (IOException) { }
                catch (SocketException) { }
                catch (ObjectDisposedException) { }
            });

        await Task.WhenAll(sends);
    }

    private static async Task SendPrivateMessageAsync(
        ConcurrentDictionary<string, ChatConnection> clients,
        string sender, string commandText)
    {
        int separator = commandText.IndexOf(' ');
        if (separator <= 0)
        {
            if (clients.TryGetValue(sender, out var self))
                await self.SendAsync("Использование: /w Имя текст");
            return;
        }

        string targetName = commandText[..separator];
        string text = commandText[(separator + 1)..];

        if (clients.TryGetValue(targetName, out var target))
            await target.SendAsync($"[Личное от {sender}]: {text}");
        else if (clients.TryGetValue(sender, out var self))
            await self.SendAsync($"Пользователь {targetName} не найден.");
    }

    private static async Task RunChatClientAsync(string host, string userName)
    {
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(host, Port);
        Console.WriteLine($"Подключено к чату {host}:{Port} под именем {userName}.");
        Console.WriteLine("Пишите сообщения. /list — участники, /w Имя текст — личное сообщение, пустая строка — выход.");

        using NetworkStream stream = tcp.GetStream();
        await FrameIO.WriteFrameAsync(stream, userName);

        Task receiving = ReceiveChatMessagesAsync(stream);

        while (!receiving.IsCompleted)
        {
            Console.Write("> ");
            string? message = Console.ReadLine();
            if (string.IsNullOrEmpty(message))
                break;

            try
            {
                await FrameIO.WriteFrameAsync(stream, message);
            }
            catch (IOException)
            {
                Console.WriteLine("Соединение с сервером потеряно.");
                break;
            }
        }

        tcp.Close();
        try { await receiving; }
        catch (IOException) { }
    }

    private static async Task ReceiveChatMessagesAsync(NetworkStream stream)
    {
        while (true)
        {
            string? message = await FrameIO.ReadFrameAsync(stream);
            if (message is null)
            {
                Console.WriteLine("\nСервер закрыл соединение.");
                return;
            }
            Console.WriteLine($"\n{message}");
        }
    }

    private sealed class ChatConnection : IDisposable
    {
        private readonly TcpClient _tcp;
        private readonly NetworkStream _stream;
        private readonly SemaphoreSlim _writeLock = new(1, 1);

        public string Name { get; }

        public ChatConnection(string name, TcpClient tcp, NetworkStream stream)
        {
            Name = name;
            _tcp = tcp;
            _stream = stream;
        }

        public async Task SendAsync(string text)
        {
            await _writeLock.WaitAsync();
            try { await FrameIO.WriteFrameAsync(_stream, text); }
            finally { _writeLock.Release(); }
        }

        public void Dispose()
        {
            _tcp.Dispose();
        }
    }
}
