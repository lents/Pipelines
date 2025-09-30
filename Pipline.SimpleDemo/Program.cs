using System.Buffers;
using System.IO.Pipelines;
using System.Text;

namespace Pipline.SimpleDemo
{    
    public class Program
    {
        public static async Task Run()
        {
            var pipe = new Pipe();

            // Задача для "производителя" - записи данных
            Task writerTask = WriteToPipe(pipe.Writer, "Hello, World!");

            // Задача для "потребителя" - чтения данных
            Task readerTask = ReadFromPipe(pipe.Reader);

            // Ждем завершения обеих задач
            await writerTask;
            await readerTask;

            Console.WriteLine("\nДемонстрация 'Hello, World!' завершена.");
        }

        static async Task WriteToPipe(PipeWriter writer, string message)
        {
            Console.WriteLine("[Producer] Начало записи.");
            // Кодируем строку в байты
            byte[] messageBytes = Encoding.UTF8.GetBytes(message);

            // Получаем буфер из PipeWriter
            // Указываем минимальный размер буфера, который нам нужен
            Memory<byte> memory = writer.GetMemory(messageBytes.Length);

            // Копируем наши байты в полученный буфер
            messageBytes.CopyTo(memory);

            // Сообщаем PipeWriter, сколько байт мы фактически записали
            writer.Advance(messageBytes.Length);

            // Отправляем данные в Pipe. ReadAsync на другом конце сможет их прочитать.
            FlushResult result = await writer.FlushAsync();

            if (result.IsCompleted)
            {
                Console.WriteLine("[Producer] Pipe Reader закрыт. Запись завершена.");
            }
            else if (result.IsCanceled)
            {
                Console.WriteLine("[Producer] Операция записи отменена.");
            }
            else
            {
                Console.WriteLine($"[Producer] Записано: \"{message}\" ({messageBytes.Length} байт)");
            }

            // Указываем, что запись завершена, больше данных не будет
            await writer.CompleteAsync();
            Console.WriteLine("[Producer] Запись завершена и PipeWriter закрыт.");
        }

        static async Task ReadFromPipe(PipeReader reader)
        {
            Console.WriteLine("[Consumer] Начало чтения.");
            while (true)
            {
                // Запрашиваем данные у PipeReader
                ReadResult result = await reader.ReadAsync();
                ReadOnlySequence<byte> buffer = result.Buffer;

                if (buffer.IsEmpty && result.IsCompleted)
                {
                    // Если буфер пуст и чтение завершено, значит больше данных не будет.
                    Console.WriteLine("[Consumer] Pipe Writer закрыт. Чтение завершено.");
                    break;
                }

                if (!buffer.IsEmpty)
                {
                    // Если в буфере есть данные, обрабатываем их
                    string receivedMessage = Encoding.UTF8.GetString(buffer.ToArray());
                    Console.WriteLine($"[Consumer] Прочитано: \"{receivedMessage}\" ({buffer.Length} байт)");

                    // Указываем PipeReader, сколько данных мы обработали.
                    // Он сможет освободить эту память.
                    reader.AdvanceTo(buffer.End);
                }

                // Проверяем, завершен ли PipeWriter. Если да, то больше данных не будет.
                if (result.IsCompleted)
                {
                    break;
                }
            }
            // Указываем, что чтение завершено, больше данных не будет
            await reader.CompleteAsync();
            Console.WriteLine("[Consumer] Чтение завершено и PipeReader закрыт.");
        }

        public static async Task Main(string[] args)
        {
            await Run();
        }
    }
}
