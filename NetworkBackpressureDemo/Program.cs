using System;
using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace NetworkBackpressureDemo
{
    public class NetworkBackpressureDemo
    {
        public static async Task DemoNetworkBackpressure()
        {
            Console.WriteLine("🌐 Демонстрация Backpressure с Network Stream");
            Console.WriteLine("════════════════════════════════════════════\n");

            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var serverEndpoint = (IPEndPoint)listener.LocalEndpoint;

            Console.WriteLine($"🔗 Сервер запущен на {serverEndpoint}");

            var serverTask = RunServer(listener);
            
            await Task.Delay(500);
            
            var clientTask = RunClient(serverEndpoint);

            await Task.WhenAll(serverTask, clientTask);
        }

        private static async Task RunServer(TcpListener listener)
        {
            try
            {
                Console.WriteLine("[Сервер] Ожидание подключения...");
                using var client = await listener.AcceptTcpClientAsync();
                Console.WriteLine("[Сервер] Клиент подключен");

                var networkStream = client.GetStream();
                
                var pipeOptions = new PipeOptions(
                    pauseWriterThreshold: 4096,   // Низкий порог для демонстрации
                    resumeWriterThreshold: 2048,
                    minimumSegmentSize: 512
                );

                var pipe = new Pipe(pipeOptions);

                // Writer: читает из сети в pipe.
                var writerTask = Task.Run(async () =>
                {
                    Console.WriteLine("[Сервер-Writer] Начинаю чтение из сети...");
                    try
                    {
                        // Оптимальный способ копирования из Stream в Pipe.
                        // Этот метод обрабатывает получение буферов, запись и backpressure.
                        await networkStream.CopyToAsync(pipe.Writer);
                        await pipe.Writer.CompleteAsync();
                        Console.WriteLine("[Сервер-Writer] Завершил чтение из сети.");
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"[Сервер-Writer] Ошибка: {ex.Message}");
                        await pipe.Writer.CompleteAsync(ex);
                    }
                });

                // Reader: обрабатывает данные из pipe (медленно!)
                var readerTask = Task.Run(async () =>
                {
                    Console.WriteLine("[Сервер-Reader] Начинаю МЕДЛЕННУЮ обработку...");
                    var reader = pipe.Reader;
                    int messageCount = 0;
                    
                    try
                    {
                        while (true)
                        {
                            var result = await reader.ReadAsync();
                            var buffer = result.Buffer;

                            if (buffer.IsEmpty && result.IsCompleted)
                                break;

                            var (processedLines, consumed) = ParseLines(buffer, ref messageCount);
                            
                            // Сообщаем pipe, сколько данных было обработано.
                            reader.AdvanceTo(consumed, buffer.End);

                            // Имитация медленной обработки для создания backpressure.
                            if (processedLines > 0)
                            {
                                await Task.Delay(500 * processedLines); // 500мс за каждую строку
                            }

                            if (result.IsCompleted)
                                break;
                        }
                        
                        await reader.CompleteAsync();
                        Console.WriteLine($"[Сервер-Reader] ✅ Завершил обработку {messageCount} сообщений");
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"[Сервер-Reader] Ошибка: {ex.Message}");
                        await reader.CompleteAsync(ex);
                    }
                });

                await Task.WhenAll(writerTask, readerTask);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Сервер] Ошибка: {ex.Message}");
            }
            finally
            {
                listener.Stop();
                Console.WriteLine("[Сервер] Остановлен");
            }
        }

        private static (int processedLines, SequencePosition consumed) ParseLines(
            ReadOnlySequence<byte> buffer, 
            ref int messageCount)
        {
            var sequenceReader = new SequenceReader<byte>(buffer);
            var consumed = sequenceReader.Position;
            int processedLines = 0;

            while (!sequenceReader.End)
            {
                if (TryReadLine(ref sequenceReader, out var line))
                {
                    messageCount++;
                    processedLines++;
                    
                    var message = GetStringFromSequence(line);
                    Console.WriteLine($"[Сервер-Reader] ✨ Обработано сообщение #{messageCount}: {message.Trim()}");
                    
                    consumed = sequenceReader.Position;
                }
                else
                {
                    break;
                }
            }

            return (processedLines, consumed);
        }

        private static string GetStringFromSequence(ReadOnlySequence<byte> sequence)
        {
            if (sequence.IsSingleSegment)
            {
                return Encoding.UTF8.GetString(sequence.FirstSpan);
            }
            else
            {
                return Encoding.UTF8.GetString(sequence.ToArray());
            }
        }

        private static bool TryReadLine(ref SequenceReader<byte> reader, out ReadOnlySequence<byte> line)
        {
            if (reader.TryReadTo(out line, (byte)'\n'))
            {
                if (!line.IsEmpty && line.Slice(line.Length - 1, 1).FirstSpan[0] == (byte)'\r')
                {
                    line = line.Slice(0, line.Length - 1);
                }
                return true;
            }

            line = default;
            return false;
        }

        private static async Task RunClient(IPEndPoint serverEndpoint)
        {
            try
            {
                await Task.Delay(1000);
                
                Console.WriteLine("[Клиент] Подключение к серверу...");
                using var client = new TcpClient();
                await client.ConnectAsync(serverEndpoint);
                
                var stream = client.GetStream();
                Console.WriteLine("[Клиент] Подключен, отправляю данные...");

                for (int i = 1; i <= 10; i++)
                {
                    var message = $"Message from client #{i}";
                    var bytes = Encoding.UTF8.GetBytes(message + "\n");
                    
                    await stream.WriteAsync(bytes);
                    await stream.FlushAsync();
                    
                    Console.WriteLine($"[Клиент] Отправлено: {message}");
                    
                    // Быстрая отправка для создания давления на сервер.
                    await Task.Delay(100);
                }

                Console.WriteLine("[Клиент] Все сообщения отправлены, закрываю соединение...");
                stream.Close();
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Клиент] Ошибка: {ex.Message}");
            }
        }
    }

    internal class Program
    {
        static async Task Main(string[] args)
        {
            await NetworkBackpressureDemo.DemoNetworkBackpressure();
            
            Console.WriteLine("\n🎯 Что произошло:");
            Console.WriteLine("1. Клиент отправляет данные быстро (каждые 100мс).");
            Console.WriteLine("2. Серверный Writer эффективно читает из сети в Pipe с помощью CopyToAsync.");
            Console.WriteLine("3. Серверный Reader обрабатывает данные медленно (500мс на сообщение).");
            Console.WriteLine("4. Pipe заполняется до порогового значения (pauseWriterThreshold).");
            Console.WriteLine("5. CopyToAsync автоматически приостанавливается, реализуя backpressure.");
            Console.WriteLine("6. Когда Reader освобождает место в Pipe, CopyToAsync возобновляет чтение.");
            Console.WriteLine("\n💡 Вывод: Backpressure работает 'из коробки' при правильном использовании Pipelines.");
            
            Console.WriteLine("\n🌟 Ограничения и решения для SequenceReader:");
            Console.WriteLine("• SequenceReader<T> является ref struct и не может пересекать границы await.");
            Console.WriteLine("• Решение: выносить всю логику парсинга в синхронные методы.");
            
            Console.WriteLine("\nНажмите любую клавишу...");
            Console.ReadKey();
        }
    }
}