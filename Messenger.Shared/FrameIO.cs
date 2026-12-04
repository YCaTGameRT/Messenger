using System.Buffers.Binary;
using System.Text;

namespace Messenger.Shared;

public static class FrameIO
{
    public const int MaxFrameSize = 64 * 1024;

    public static async Task WriteFrameAsync(Stream stream, string text)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(text);

        byte[] body = Encoding.UTF8.GetBytes(text);
        if (body.Length > MaxFrameSize)
            throw new InvalidDataException($"Кадр слишком большой: {body.Length} байт.");

        byte[] header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, body.Length);

        await stream.WriteAsync(header);
        if (body.Length > 0)
            await stream.WriteAsync(body);
        await stream.FlushAsync();
    }

    public static async Task<string?> ReadFrameAsync(Stream stream)
    {
        ArgumentNullException.ThrowIfNull(stream);

        byte[] header = new byte[4];
        bool hasHeader = await ReadExactlyAsync(stream, header, allowCleanEof: true);
        if (!hasHeader)
            return null;

        int length = BinaryPrimitives.ReadInt32BigEndian(header);
        if (length < 0 || length > MaxFrameSize)
            throw new InvalidDataException($"Недопустимый размер кадра: {length} байт.");

        byte[] body = new byte[length];
        if (length > 0)
            await ReadExactlyAsync(stream, body, allowCleanEof: false);

        return Encoding.UTF8.GetString(body);
    }

    private static async Task<bool> ReadExactlyAsync(
        Stream stream, byte[] buffer, bool allowCleanEof)
    {
        int offset = 0;
        while (offset < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(offset));
            if (read == 0)
            {
                if (offset == 0 && allowCleanEof)
                    return false;

                throw new EndOfStreamException("Соединение закрыто внутри кадра.");
            }

            offset += read;
        }

        return true;
    }
}
