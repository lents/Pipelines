using System.Buffers;
using System.IO.Pipelines;
using System.Text;

namespace PIpeWriteManyStrings
{
    internal class Program
    {
        public static async Task WriteDataToPipeAsync(PipeWriter writer)
        {
            Console.WriteLine("Writer: Начинаю запись данных...");

            for (int i = 0; i < 5; i++)
            {
                string message = $"Hello from writer, message {i}!\n";
                byte[] encodedMessage = Encoding.UTF8.GetBytes(message);

                // Шаг 1: Получаем буфер для записи
                // sizeHint можно использовать для запроса минимального размера
                Memory<byte> buffer = writer.GetMemory(encodedMessage.Length);

                // Проверяем, что буфер достаточно большой
                if (buffer.Length < encodedMessage.Length)
                {
                    // В реальном приложении здесь можно обработать ситуацию,
                    // если буфер слишком мал (например, запросить больший или записать частями)
                    Console.WriteLine($"Writer: Полученный буфер слишком мал ({buffer.Length} байт) для сообщения в {encodedMessage.Length} байт.");
                    // Для простоты примера мы просто усекаем сообщение
                    encodedMessage = encodedMessage.AsMemory(0, buffer.Length).ToArray();
                }

                // Шаг 2: Записываем данные в буфер
                encodedMessage.CopyTo(buffer);

                // Шаг 3: Уведомляем PipeWriter о количестве записанных байтов
                writer.Advance(encodedMessage.Length);

                // Шаг 4: Подтверждаем запись данных в PipeReader
                FlushResult result = await writer.FlushAsync();

                if (result.IsCanceled)
                {
                    Console.WriteLine("Writer: Запись отменена.");
                    break;
                }
                if (result.IsCompleted)
                {
                    Console.WriteLine("Writer: Читатель завершил работу, прекращаю запись.");
                    break;
                }

                Console.WriteLine($"Writer: Записано {encodedMessage.Length} байт (сообщение {i}).");
                await Task.Delay(100); // Имитация работы
            }

            // Шаг 5: Сигнализируем об окончании записи
            await writer.CompleteAsync(); // Используем асинхронную версию
            Console.WriteLine("Writer: Запись завершена и PipeWriter завершен.");
        }

        public static async Task ReadDataFromPipeAsync(PipeReader reader)
        {
            Console.WriteLine("Reader: Начинаю чтение данных...");

            while (true)
            {
                // Ждем, пока в PipeReader появятся данные
                ReadResult result = await reader.ReadAsync();
                ReadOnlySequence<byte> buffer = result.Buffer;
                SequencePosition consumed = buffer.Start;
                SequencePosition examined = buffer.End;

                if (buffer.IsEmpty && result.IsCompleted)
                {
                    Console.WriteLine("Reader: Больше нет данных для чтения, и writer завершил работу.");
                    break;
                }

                // В реальном приложении здесь была бы логика парсинга протокола.
                // Для демонстрации мы просто ищем символ новой строки.
                SequencePosition? position = buffer.PositionOf((byte)'\n');

                if (position == null)
                {
                    // Если нет полной строки, и writer еще не завершил работу,
                    // мы не можем обработать текущий буфер полностью.
                    examined = buffer.End;
                    if (result.IsCompleted)
                    {
                        // Если writer завершен, и нет новой строки,
                        // значит, это последнее неполное сообщение.
                        // Обрабатываем его как есть.
                        string finalMessage = Encoding.UTF8.GetString(buffer.ToArray());
                        Console.WriteLine($"Reader: Получено (последнее): '{finalMessage.Trim()}'");
                        consumed = buffer.End;
                    }
                    else
                    {
                        // Если writer не завершен, а полной строки нет,
                        // то мы просто ждем следующего ReadAsync,
                        // чтобы получить больше данных.
                        consumed = buffer.Start; // Потребляем ничего
                        examined = buffer.End;   // Просмотрели все
                    }
                }
                else
                {
                    // Мы нашли полную строку
                    ReadOnlySequence<byte> line = buffer.Slice(0, position.Value);
                    string message = Encoding.UTF8.GetString(line.ToArray());
                    Console.WriteLine($"Reader: Получено: '{message.Trim()}'");

                    // Продвигаем позицию на 1 байт за символ новой строки
                    consumed = buffer.GetPosition(1, position.Value); // +1 для символа новой строки
                    examined = buffer.End;
                }

                // Вызываем AdvanceTo ровно один раз для каждого ReadResult
                reader.AdvanceTo(consumed, examined);

                if (result.IsCompleted)
                {
                    Console.WriteLine("Reader: Writer завершил работу, и больше нет данных для чтения.");
                    break;
                }
            }

            await reader.CompleteAsync(); // Завершаем работу PipeReader
            Console.WriteLine("Reader: Чтение завершено и PipeReader завершен.");
        }

        public static async Task Main(string[] args)
        {
            Pipe pipe = new Pipe();

            // Запускаем задачи записи и чтения
            Task writerTask = WriteDataToPipeAsync(pipe.Writer);
            Task readerTask = ReadDataFromPipeAsync(pipe.Reader);

            // Ждем завершения обеих задач
            await Task.WhenAll(writerTask, readerTask);

            Console.WriteLine("\nВсе операции с Pipe завершены.");
        }

    }
}
