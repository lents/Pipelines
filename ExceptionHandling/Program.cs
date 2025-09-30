using System.Buffers;
using System.IO.Pipelines;
using System.Text;

namespace ExceptionHandling
{
    public static class PipelineExceptionDemo
    {
        private static int _scenarioNumber = 1;

        // Сценарий 1: Исключение в Reader
        public static async Task DemoReaderException()
        {
            Console.WriteLine($"\n=== Сценарий {_scenarioNumber++}: Исключение в Reader ===");

            var pipe = new Pipe();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

            // Writer задача
            var writerTask = Task.Run(async () =>
            {
                try
                {
                    var writer = pipe.Writer;
                    for (int i = 0; i < 5; i++)
                    {
                        var message = $"Message {i}\n";
                        var bytes = Encoding.UTF8.GetBytes(message);
                        var memory = writer.GetMemory(bytes.Length);
                        bytes.CopyTo(memory);
                        writer.Advance(bytes.Length);
                        await writer.FlushAsync(cts.Token);
                        await Task.Delay(100, cts.Token);
                    }
                    await writer.CompleteAsync();
                    Console.WriteLine("[Writer]: Успешно завершил запись");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Writer]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Writer.CompleteAsync(ex);
                }
            });

            // Reader задача с исключением
            var readerTask = Task.Run(async () =>
            {
                try
                {
                    var reader = pipe.Reader;
                    int messageCount = 0;

                    while (true)
                    {
                        var result = await reader.ReadAsync(cts.Token);
                        var buffer = result.Buffer;

                        if (buffer.IsEmpty && result.IsCompleted)
                            break;

                        var position = buffer.PositionOf((byte)'\n');
                        if (position.HasValue)
                        {
                            var line = buffer.Slice(0, position.Value);
                            var message = Encoding.UTF8.GetString(line);
                            Console.WriteLine($"[Reader]: Получено: {message}");

                            messageCount++;
                            // Симулируем исключение на 3-м сообщении
                            if (messageCount == 3)
                            {
                                throw new InvalidOperationException("Симулированная ошибка обработки данных");
                            }

                            reader.AdvanceTo(buffer.GetPosition(1, position.Value));
                        }
                        else
                        {
                            reader.AdvanceTo(buffer.Start, buffer.End);
                        }
                    }

                    await reader.CompleteAsync();
                    Console.WriteLine("[Reader]: Успешно завершил чтение");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Reader]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Reader.CompleteAsync(ex);
                }
            });

            try
            {
                await Task.WhenAll(writerTask, readerTask);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Main]: Перехвачено исключение - {ex.GetType().Name}: {ex.Message}");
            }
        }

        // Сценарий 2: Исключение в Writer
        public static async Task DemoWriterException()
        {
            Console.WriteLine($"\n=== Сценарий {_scenarioNumber++}: Исключение в Writer ===");

            var pipe = new Pipe();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

            // Writer задача с исключением
            var writerTask = Task.Run(async () =>
            {
                try
                {
                    var writer = pipe.Writer;
                    for (int i = 0; i < 5; i++)
                    {
                        // Симулируем исключение на 3-й итерации
                        if (i == 3)
                        {
                            throw new UnauthorizedAccessException("Симулированная ошибка доступа при записи");
                        }

                        var message = $"Message {i}\n";
                        var bytes = Encoding.UTF8.GetBytes(message);
                        var memory = writer.GetMemory(bytes.Length);
                        bytes.CopyTo(memory);
                        writer.Advance(bytes.Length);
                        await writer.FlushAsync(cts.Token);
                        Console.WriteLine($"[Writer]: Записано сообщение {i}");
                        await Task.Delay(100, cts.Token);
                    }
                    await writer.CompleteAsync();
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Writer]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Writer.CompleteAsync(ex);
                }
            });

            // Reader задача
            var readerTask = Task.Run(async () =>
            {
                try
                {
                    var reader = pipe.Reader;

                    while (true)
                    {
                        try
                        {
                            var result = await reader.ReadAsync(cts.Token);
                            var buffer = result.Buffer;

                            // Проверяем, завершился ли writer с ошибкой
                            if (result.IsCompleted && buffer.IsEmpty)
                                break;

                            var position = buffer.PositionOf((byte)'\n');
                            if (position.HasValue)
                            {
                                var line = buffer.Slice(0, position.Value);
                                var message = Encoding.UTF8.GetString(line);
                                Console.WriteLine($"[Reader]: Получено: {message}");
                                reader.AdvanceTo(buffer.GetPosition(1, position.Value));
                            }
                            else
                            {
                                reader.AdvanceTo(buffer.Start, buffer.End);
                            }
                        }
                        catch (InvalidDataException ex)
                        {
                            Console.WriteLine($"[Reader]: Writer завершился с ошибкой - {ex.Message}");
                            break;
                        }
                    }

                    await reader.CompleteAsync();
                    Console.WriteLine("[Reader]: Завершил чтение (Writer завершился с ошибкой)");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Reader]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Reader.CompleteAsync(ex);
                }
            });

            try
            {
                await Task.WhenAll(writerTask, readerTask);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Main]: Перехвачено исключение - {ex.GetType().Name}: {ex.Message}");
            }
        }

        // Сценарий 3: Обработка отмены (Cancellation)
        public static async Task DemoCancellation()
        {
            Console.WriteLine($"\n=== Сценарий {_scenarioNumber++}: Обработка отмены (Cancellation) ===");

            var pipe = new Pipe();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2)); // Короткий таймаут

            // Writer задача
            var writerTask = Task.Run(async () =>
            {
                try
                {
                    var writer = pipe.Writer;
                    for (int i = 0; i < 10; i++) // Пытаемся записать 10 сообщений
                    {
                        var message = $"Message {i}\n";
                        var bytes = Encoding.UTF8.GetBytes(message);
                        var memory = writer.GetMemory(bytes.Length);
                        bytes.CopyTo(memory);
                        writer.Advance(bytes.Length);

                        // Используем cancellation token
                        await writer.FlushAsync(cts.Token);
                        Console.WriteLine($"[Writer]: Записано сообщение {i}");
                        await Task.Delay(500, cts.Token); // Медленная запись
                    }
                    await writer.CompleteAsync();
                    Console.WriteLine("[Writer]: Успешно завершил запись");
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine("[Writer]: Операция была отменена");
                    await pipe.Writer.CompleteAsync();
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Writer]: Неожиданная ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Writer.CompleteAsync(ex);
                }
            });

            // Reader задача
            var readerTask = Task.Run(async () =>
            {
                try
                {
                    var reader = pipe.Reader;

                    while (!cts.Token.IsCancellationRequested)
                    {
                        var result = await reader.ReadAsync(cts.Token);
                        var buffer = result.Buffer;

                        if (buffer.IsEmpty && result.IsCompleted)
                            break;

                        var position = buffer.PositionOf((byte)'\n');
                        if (position.HasValue)
                        {
                            var line = buffer.Slice(0, position.Value);
                            var message = Encoding.UTF8.GetString(line);
                            Console.WriteLine($"[Reader]: Получено: {message}");
                            reader.AdvanceTo(buffer.GetPosition(1, position.Value));
                        }
                        else
                        {
                            reader.AdvanceTo(buffer.Start, buffer.End);
                        }
                    }

                    await reader.CompleteAsync();
                    Console.WriteLine("[Reader]: Завершил чтение");
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine("[Reader]: Операция была отменена");
                    await pipe.Reader.CompleteAsync();
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Reader]: Неожиданная ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Reader.CompleteAsync(ex);
                }
            });

            try
            {
                await Task.WhenAll(writerTask, readerTask);
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("[Main]: Главная операция была отменена");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Main]: Перехвачено исключение - {ex.GetType().Name}: {ex.Message}");
            }
        }

        // Сценарий 4: Правильная очистка ресурсов
        public static async Task DemoProperCleanup()
        {
            Console.WriteLine($"\n=== Сценарий {_scenarioNumber++}: Правильная очистка ресурсов ===");

            var pipe = new Pipe();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            Exception? writerException = null;
            Exception? readerException = null;

            // Writer задача с правильной очисткой
            var writerTask = Task.Run(async () =>
            {
                PipeWriter? writer = null;
                try
                {
                    writer = pipe.Writer;
                    for (int i = 0; i < 3; i++)
                    {
                        var message = $"Message {i}\n";
                        var bytes = Encoding.UTF8.GetBytes(message);
                        var memory = writer.GetMemory(bytes.Length);
                        bytes.CopyTo(memory);
                        writer.Advance(bytes.Length);
                        await writer.FlushAsync(cts.Token);
                        Console.WriteLine($"[Writer]: Записано сообщение {i}");
                        await Task.Delay(100, cts.Token);
                    }

                    // Симулируем исключение после записи данных
                    throw new FileNotFoundException("Симулированная ошибка файловой системы");
                }
                catch (Exception ex)
                {
                    writerException = ex;
                    Console.WriteLine($"[Writer]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                }
                finally
                {
                    // Важно: всегда завершаем writer, даже при исключении
                    if (writer != null)
                    {
                        await writer.CompleteAsync(writerException);
                        Console.WriteLine("[Writer]: Ресурсы очищены");
                    }
                }
            });

            // Reader задача с правильной очисткой
            var readerTask = Task.Run(async () =>
            {
                PipeReader? reader = null;
                try
                {
                    reader = pipe.Reader;

                    while (true)
                    {
                        var result = await reader.ReadAsync(cts.Token);
                        var buffer = result.Buffer;

                        if (buffer.IsEmpty && result.IsCompleted)
                            break;

                        var position = buffer.PositionOf((byte)'\n');
                        if (position.HasValue)
                        {
                            var line = buffer.Slice(0, position.Value);
                            var message = Encoding.UTF8.GetString(line);
                            Console.WriteLine($"[Reader]: Получено: {message}");
                            reader.AdvanceTo(buffer.GetPosition(1, position.Value));
                        }
                        else
                        {
                            reader.AdvanceTo(buffer.Start, buffer.End);
                        }
                    }

                    Console.WriteLine("[Reader]: Все данные прочитаны, writer завершился");
                }
                catch (Exception ex)
                {
                    readerException = ex;
                    Console.WriteLine($"[Reader]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                }
                finally
                {
                    // Важно: всегда завершаем reader, даже при исключении
                    if (reader != null)
                    {
                        await reader.CompleteAsync(readerException);
                        Console.WriteLine("[Reader]: Ресурсы очищены");
                    }
                }
            });

            try
            {
                await Task.WhenAll(writerTask, readerTask);
                Console.WriteLine("[Main]: Обе задачи завершены");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Main]: Перехвачено исключение - {ex.GetType().Name}: {ex.Message}");
            }

            // Отчет о состоянии
            Console.WriteLine($"[Cleanup]: Writer exception: {writerException?.GetType().Name ?? "None"}");
            Console.WriteLine($"[Cleanup]: Reader exception: {readerException?.GetType().Name ?? "None"}");
        }

        // Сценарий 5: Обработка множественных исключений
        public static async Task DemoMultipleExceptions()
        {
            Console.WriteLine($"\n=== Сценарий {_scenarioNumber++}: Множественные исключения ===");

            var pipe = new Pipe();
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            var tasks = new List<Task>();

            // Несколько writer задач
            for (int writerIndex = 0; writerIndex < 2; writerIndex++)
            {
                int index = writerIndex;
                var writerTask = Task.Run(async () =>
                {
                    try
                    {
                        // Только первый writer может писать в pipe
                        if (index == 0)
                        {
                            var writer = pipe.Writer;
                            for (int i = 0; i < 3; i++)
                            {
                                var message = $"Writer{index}-Message{i}\n";
                                var bytes = Encoding.UTF8.GetBytes(message);
                                var memory = writer.GetMemory(bytes.Length);
                                bytes.CopyTo(memory);
                                writer.Advance(bytes.Length);
                                await writer.FlushAsync(cts.Token);
                                Console.WriteLine($"[Writer{index}]: Записано сообщение {i}");
                                await Task.Delay(200, cts.Token);
                            }
                            await writer.CompleteAsync();
                        }
                        else
                        {
                            // Второй writer симулирует ошибку
                            await Task.Delay(300);
                            throw new ArgumentException($"Writer{index} не может получить доступ к pipe");
                        }
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"[Writer{index}]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                        throw; // Перебрасываем исключение
                    }
                });
                tasks.Add(writerTask);
            }

            // Reader задача
            var readerTask = Task.Run(async () =>
            {
                try
                {
                    var reader = pipe.Reader;

                    while (true)
                    {
                        var result = await reader.ReadAsync(cts.Token);
                        var buffer = result.Buffer;

                        if (buffer.IsEmpty && result.IsCompleted)
                            break;

                        var position = buffer.PositionOf((byte)'\n');
                        if (position.HasValue)
                        {
                            var line = buffer.Slice(0, position.Value);
                            var message = Encoding.UTF8.GetString(line);
                            Console.WriteLine($"[Reader]: Получено: {message}");
                            reader.AdvanceTo(buffer.GetPosition(1, position.Value));
                        }
                        else
                        {
                            reader.AdvanceTo(buffer.Start, buffer.End);
                        }
                    }

                    await reader.CompleteAsync();
                    Console.WriteLine("[Reader]: Завершил чтение");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Reader]: Ошибка - {ex.GetType().Name}: {ex.Message}");
                    await pipe.Reader.CompleteAsync(ex);
                    throw;
                }
            });
            tasks.Add(readerTask);

            // Ожидаем все задачи и собираем исключения
            var exceptions = new List<Exception>();

            foreach (var task in tasks)
            {
                try
                {
                    await task;
                }
                catch (Exception ex)
                {
                    exceptions.Add(ex);
                }
            }

            if (exceptions.Count > 0)
            {
                Console.WriteLine($"[Main]: Перехвачено {exceptions.Count} исключений:");
                for (int i = 0; i < exceptions.Count; i++)
                {
                    Console.WriteLine($"  {i + 1}. {exceptions[i].GetType().Name}: {exceptions[i].Message}");
                }
            }
            else
            {
                Console.WriteLine("[Main]: Все задачи завершены успешно");
            }
        }

        public static async Task Main(string[] args)
        {
            Console.WriteLine("🚨 Демонстрация обработки исключений в System.IO.Pipelines\n");

            try
            {
                // Запускаем все сценарии
                await DemoReaderException();

                Console.WriteLine("\nНажмите любую клавишу для следующего сценария...");
                Console.ReadKey();

                await DemoWriterException();

                Console.WriteLine("\nНажмите любую клавишу для следующего сценария...");
                Console.ReadKey();

                await DemoCancellation();

                Console.WriteLine("\nНажмите любую клавишу для следующего сценария...");
                Console.ReadKey();

                await DemoProperCleanup();

                Console.WriteLine("\nНажмите любую клавишу для последнего сценария...");
                Console.ReadKey();

                await DemoMultipleExceptions();

                Console.WriteLine("\n✅ Все демонстрации завершены!");
                Console.WriteLine("\n📋 Основные принципы обработки исключений в Pipelines:");
                Console.WriteLine("• Всегда используйте try-catch-finally блоки");
                Console.WriteLine("• Обязательно вызывайте CompleteAsync() в finally блоке");
                Console.WriteLine("• Передавайте исключения в CompleteAsync() для уведомления другой стороны");
                Console.WriteLine("• Используйте CancellationToken для graceful shutdown");
                Console.WriteLine("• Обрабатывайте OperationCanceledException отдельно");
                Console.WriteLine("• При множественных задачах собирайте все исключения");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\n❌ Критическая ошибка в Main: {ex.GetType().Name}: {ex.Message}");
            }
        }
    }
}
