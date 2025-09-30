using System.Buffers;
using System.IO.Pipelines;
using System.Text;

namespace ReadByLines
{
    public static class PipeReaderExample
    {
        public static async Task ProcessLinesFromPipe(PipeReader reader)
        {
            while (true)
            {
                // 1. Запрашиваем данные из PipeReader
                ReadResult result = await reader.ReadAsync();
                ReadOnlySequence<byte> buffer = result.Buffer;
                
                // Проверяем, завершен ли PipeWriter и нет ли больше данных.
                if (buffer.IsEmpty && result.IsCompleted)
                {
                    Console.WriteLine("[Парсер]: PipeWriter завершил запись и больше нет данных.");
                    break;
                }

                // 2. Используем встроенный метод PositionOf для поиска разделителя
                SequencePosition? position = buffer.PositionOf((byte)'\n');
                
                if (position.HasValue)
                {
                    // 3. Если разделитель найден, извлекаем строку
                    ReadOnlySequence<byte> lineBytes = buffer.Slice(0, position.Value);
                    
                    // Декодируем байты в строку (без '\n')
                    string line = Encoding.UTF8.GetString(lineBytes).TrimEnd('\r');
                    Console.WriteLine($"[Парсер]: Обработана строка: \"{line}\"");
                    
                    // 4. Сообщаем PipeReader, сколько данных мы потребили
                    // Сдвигаемся на позицию СРАЗУ ПОСЛЕ разделителя
                    SequencePosition consumed = buffer.GetPosition(1, position.Value);
                    reader.AdvanceTo(consumed, buffer.End);
                }
                else
                {
                    // 5. Если разделитель не найден
                    if (result.IsCompleted)
                    {
                        // Если writer завершен, обрабатываем оставшиеся данные как последнюю строку
                        if (!buffer.IsEmpty)
                        {
                            string finalChunk = Encoding.UTF8.GetString(buffer).TrimEnd('\r', '\n');
                            if (!string.IsNullOrEmpty(finalChunk))
                            {
                                Console.WriteLine($"[Парсер]: Обработана последняя часть данных: \"{finalChunk}\"");
                            }
                        }
                        reader.AdvanceTo(buffer.End);
                        break;
                    }
                    else
                    {
                        // Если writer не завершен, ждем больше данных
                        Console.WriteLine($"[Парсер]: Разделитель не найден, просмотрено {buffer.Length} байт.");
                        reader.AdvanceTo(buffer.Start, buffer.End); // Мы просмотрели весь доступный буфер
                    }
                }
            }
        }

        public static async Task RunPipeExample()
        {
            Pipe pipe = new Pipe();
            PipeWriter writer = pipe.Writer;
            PipeReader reader = pipe.Reader;

            // Запуск писателя в фоновом потоке
            _ = Task.Run(async () =>
            {
                Console.WriteLine("[Писатель]: Записываем данные...");
                await writer.WriteAsync(Encoding.UTF8.GetBytes("Hello\nWorld\r\nThis "));
                await Task.Delay(100); // Имитируем задержку
                await writer.WriteAsync(Encoding.UTF8.GetBytes("is a test\nmessage.\nAnd the end."));
                await writer.CompleteAsync(); // Сообщаем, что больше ничего не будет записано
                Console.WriteLine("[Писатель]: Запись завершена.");
            });

            // Запуск читателя
            await ProcessLinesFromPipe(reader);

            Console.WriteLine("Пример завершен.");
        }

        public async static Task Main(string[] args)
        {
            await RunPipeExample();
        }
    }
}
