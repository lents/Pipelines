using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Text;

public static class ServerPipeDemo
{
    private static long _processedBytes = 0;
    private static long _writtenBytes = 0;
    private static bool _stopProcessing = false;

    // Метод для "обработки" одной строки
    private static void ProcessLine(string line)
    {
        // В реальном приложении здесь была бы логика обработки
        // Console.WriteLine($"[Сервер]: Обработана строка: \"{line}\"");
        Interlocked.Add(ref _processedBytes, line.Length + 1); // +1 для '\n'
    }

    // Читатель PipeReader (имитация серверного обработчика)
    public static async Task ServerReadLoop(PipeReader reader, CancellationTokenSource cts, int processingDelayMs = 1)
    {
        Console.WriteLine($"[Сервер]: Запущен цикл чтения с задержкой {processingDelayMs}мс...");
        Stopwatch sw = Stopwatch.StartNew();

        while (!_stopProcessing && !cts.IsCancellationRequested)
        {
            try
            {
                ReadResult result = await reader.ReadAsync(cts.Token);
                ReadOnlySequence<byte> buffer = result.Buffer;

                // Проверяем, завершен ли PipeWriter и нет ли больше данных
                if (buffer.IsEmpty && result.IsCompleted)
                {
                    Console.WriteLine("[Сервер]: PipeWriter завершил запись, и больше нет данных.");
                    break;
                }

                // Используем встроенный метод PositionOf для поиска разделителя
                SequencePosition? position = buffer.PositionOf((byte)'\n');

                if (position.HasValue)
                {
                    // Если разделитель найден, извлекаем строку
                    ReadOnlySequence<byte> lineBytes = buffer.Slice(0, position.Value);
                    string line = Encoding.UTF8.GetString(lineBytes).TrimEnd('\r');
                    ProcessLine(line); // Обработка строки

                    // Сдвигаемся на позицию СРАЗУ ПОСЛЕ разделителя
                    SequencePosition consumed = buffer.GetPosition(1, position.Value);
                    reader.AdvanceTo(consumed, buffer.End);
                }
                else
                {
                    // Если разделитель не найден
                    if (result.IsCompleted)
                    {
                        // Если writer завершен, обрабатываем оставшиеся данные как последнюю строку
                        if (!buffer.IsEmpty)
                        {
                            string finalChunk = Encoding.UTF8.GetString(buffer).TrimEnd('\r', '\n');
                            if (!string.IsNullOrEmpty(finalChunk))
                            {
                                ProcessLine(finalChunk);
                            }
                        }
                        reader.AdvanceTo(buffer.End);
                        break;
                    }
                    else
                    {
                        // Если writer не завершен, ждем больше данных
                        reader.AdvanceTo(buffer.Start, buffer.End); // Просматриваем весь буфер, но не потребляем
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[Сервер]: Чтение отменено.");
                break;
            }

            // Имитируем задержку обработки для демонстрации backpressure
            if (processingDelayMs > 0)
            {
                await Task.Delay(processingDelayMs);
            }
        }
        
        sw.Stop();
        Console.WriteLine($"[Сервер]: Цикл чтения завершен. Обработано байт: {_processedBytes}. Время: {sw.ElapsedMilliseconds} мс");
        await reader.CompleteAsync();
    }

    // Писатель PipeWriter (имитация клиента, посылающего данные)
    public static async Task ClientWriteLoop(PipeWriter writer, CancellationTokenSource cts, int totalBytesToWrite)
    {
        Console.WriteLine($"[Клиент]: Запущен цикл записи. Всего байт: {totalBytesToWrite}");
        string lineTemplate = "This is a test line from client. "; // Длина ~34 байт
        byte[] lineBytes = Encoding.UTF8.GetBytes(lineTemplate + '\n');
        long bytesWritten = 0;
        Stopwatch sw = Stopwatch.StartNew();
        int backpressureCount = 0;

        try
        {
            while (bytesWritten < totalBytesToWrite && !cts.IsCancellationRequested)
            {
                Memory<byte> buffer = writer.GetMemory(lineBytes.Length);
                lineBytes.CopyTo(buffer.Span);
                writer.Advance(lineBytes.Length);
                bytesWritten += lineBytes.Length;
                Interlocked.Exchange(ref _writtenBytes, bytesWritten);

                // Измеряем время FlushAsync - если оно долгое, значит сработал backpressure
                var flushStart = Stopwatch.GetTimestamp();
                FlushResult result = await writer.FlushAsync(cts.Token);
                var flushTime = Stopwatch.GetElapsedTime(flushStart);

                if (result.IsCanceled)
                {
                    Console.WriteLine("[Клиент]: Запись отменена.");
                    break;
                }

                if (result.IsCompleted)
                {
                    Console.WriteLine("[Клиент]: Читатель завершил работу.");
                    break;
                }

                // Если flush занял больше 5мс, вероятно сработал backpressure
                if (flushTime.TotalMilliseconds > 5)
                {
                    backpressureCount++;
                    Console.WriteLine($"[Клиент]: 🛑 Backpressure! Flush занял {flushTime.TotalMilliseconds:F1}мс (событие #{backpressureCount})");
                }

                // НЕ добавляем задержку - пусть writer пишет максимально быстро
                // чтобы создать давление на pipe
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("[Клиент]: Запись отменена.");
        }
        finally
        {
            await writer.CompleteAsync();
            sw.Stop();
            Console.WriteLine($"[Клиент]: Запись завершена. Записано байт: {bytesWritten}. Время: {sw.ElapsedMilliseconds} мс. Backpressure событий: {backpressureCount}");
        }
    }

    public static async Task RunBackpressureDemo(string demoName, PipeOptions options, int readerDelayMs = 1)
    {
        Console.WriteLine($"\n=== {demoName} ===");
        Console.WriteLine($"PauseWriterThreshold: {options.PauseWriterThreshold} байт");
        Console.WriteLine($"ResumeWriterThreshold: {options.ResumeWriterThreshold} байт");
        Console.WriteLine($"MinimumSegmentSize: {options.MinimumSegmentSize} байт");
        Console.WriteLine($"Задержка читателя: {readerDelayMs}мс");

        Pipe pipe = new Pipe(options);

        CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        _processedBytes = 0;
        _writtenBytes = 0;
        _stopProcessing = false;

        // Запуск клиента (писателя) и сервера (читателя)
        var writerTask = ClientWriteLoop(pipe.Writer, cts, 1 * 1024 * 1024); // 1 MB данных
        var readerTask = ServerReadLoop(pipe.Reader, cts, readerDelayMs);

        // Отслеживание backpressure
        var monitorTask = Task.Run(async () =>
        {
            long lastWritten = 0;
            int stuckCount = 0;

            while (!cts.IsCancellationRequested && (!writerTask.IsCompleted || !readerTask.IsCompleted))
            {
                await Task.Delay(1000); // Каждую секунду
                var currentMemory = Process.GetCurrentProcess().WorkingSet64;
                long currentWritten = Interlocked.Read(ref _writtenBytes);
                long currentProcessed = _processedBytes;
                
                long backlog = currentWritten - currentProcessed;
                
                Console.WriteLine($"[Монитор]: Записано: {currentWritten / 1024}KB, Обработано: {currentProcessed / 1024}KB, " +
                                $"Отставание: {backlog / 1024}KB, Память: {currentMemory / (1024 * 1024)}MB");

                // Определяем, заблокирован ли writer из-за backpressure  
                if (currentWritten == lastWritten && currentWritten > 0 && !writerTask.IsCompleted)
                {
                    stuckCount++;
                    if (stuckCount >= 1)
                    {
                        Console.WriteLine($"[Монитор]: ⚠️  BACKPRESSURE АКТИВЕН! Writer заблокирован уже {stuckCount} сек.");
                    }
                }
                else
                {
                    if (stuckCount > 0)
                    {
                        Console.WriteLine($"[Монитор]: ✅ Backpressure снят, writer продолжает работу.");
                    }
                    stuckCount = 0;
                }

                lastWritten = currentWritten;
            }
        });

        await Task.WhenAny(Task.WhenAll(writerTask, readerTask, monitorTask), Task.Delay(TimeSpan.FromSeconds(25)));

        if (!cts.IsCancellationRequested)
        {
            Console.WriteLine("Демонстрация по таймауту, отмена всех задач.");
            cts.Cancel();
            _stopProcessing = true;
        }

        await Task.WhenAll(writerTask, readerTask);

        Console.WriteLine($"=== {demoName} завершена ===");
        Console.WriteLine($"Всего записано: {_writtenBytes / 1024}KB, обработано: {_processedBytes / 1024}KB");
        Console.WriteLine();
    }

    public static async Task Main(string[] args)
    {
        Console.WriteLine("🚀 Демонстрация Backpressure в System.IO.Pipelines\n");

        // Демо 1: Очень низкие пороги backpressure - частое срабатывание
        var veryLowThresholdOptions = new PipeOptions(
            pauseWriterThreshold: 4096,   // 4 KB - очень низкий порог
            resumeWriterThreshold: 2048,  // 2 KB 
            minimumSegmentSize: 512       // 512 байт
        );
        await RunBackpressureDemo("Демо 1: Очень низкие пороги backpressure", veryLowThresholdOptions, readerDelayMs: 200);

        Console.WriteLine("Нажмите любую клавишу для следующей демонстрации...");
        Console.ReadKey();

        // Демо 2: Высокие пороги backpressure - редкое срабатывание
        var highThresholdOptions = new PipeOptions(
            pauseWriterThreshold: 256 * 1024,  // 256 KB - высокий порог
            resumeWriterThreshold: 128 * 1024, // 128 KB
            minimumSegmentSize: 4096           // 4 KB
        );
        await RunBackpressureDemo("Демо 2: Высокие пороги backpressure", highThresholdOptions, readerDelayMs: 200);

        Console.WriteLine("Нажмите любую клавишу для следующей демонстрации...");
        Console.ReadKey();

        // Демо 3: Быстрый читатель - backpressure почти не срабатывает
        await RunBackpressureDemo("Демо 3: Быстрый читатель", veryLowThresholdOptions, readerDelayMs: 1);

        Console.WriteLine("\n✅ Все демонстрации завершены!");
        Console.WriteLine("\nВыводы:");
        Console.WriteLine("• Низкие пороги = частое срабатывание backpressure, меньше памяти");
        Console.WriteLine("• Высокие пороги = редкое срабатывание backpressure, больше памяти");
        Console.WriteLine("• Медленный читатель = больше backpressure событий");
        Console.WriteLine("• Быстрый читатель = меньше backpressure событий");
    }
}