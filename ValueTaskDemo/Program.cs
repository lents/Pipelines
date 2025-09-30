using System;
using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Threading.Tasks;

namespace ValueTaskDemo
{
    public class ValueTaskVsTaskDemo
    {
        public static async Task DemoPerformanceDifference()
        {
            Console.WriteLine("🚀 Демонстрация ValueTask vs Task в Pipelines\n");

            // Создаем pipe с большим буфером для минимизации backpressure
            var options = new PipeOptions(
                pauseWriterThreshold: 10 * 1024 * 1024,  // 10MB
                resumeWriterThreshold: 5 * 1024 * 1024   // 5MB  
            );
            var pipe = new Pipe(options);

            // Запускаем reader чтобы освобождать данные
            var readerTask = Task.Run(async () =>
            {
                var reader = pipe.Reader;
                try
                {
                    while (true)
                    {
                        var result = await reader.ReadAsync();
                        if (result.IsCompleted && result.Buffer.IsEmpty)
                            break;
                        
                        reader.AdvanceTo(result.Buffer.End); // Освобождаем все данные
                    }
                    await reader.CompleteAsync();
                }
                catch { }
            });

            const int iterations = 100_000;
            var data = new byte[100]; // 100 байт данных

            // Измеряем производительность ValueTask (реальный FlushAsync)
            await MeasureFlushPerformance("ValueTask (FlushAsync)", pipe.Writer, data, iterations);

            // Завершаем pipe
            await pipe.Writer.CompleteAsync();
            await readerTask;

            Console.WriteLine("\n💡 Объяснение результатов:");
            Console.WriteLine("• ValueTask позволяет избежать аллокаций в hot path");
            Console.WriteLine("• Когда операция завершается синхронно, Task не создается");
            Console.WriteLine("• В pipelines большинство FlushAsync() завершаются синхронно");
            Console.WriteLine("• Экономия памяти = меньше GC = выше производительность");
        }

        private static async Task MeasureFlushPerformance(string testName, PipeWriter writer, byte[] data, int iterations)
        {
            // Прогрев
            for (int i = 0; i < 1000; i++)
            {
                writer.Write(data);
                await writer.FlushAsync();
            }

            // Принудительная сборка мусора перед измерением
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            var initialMemory = GC.GetTotalMemory(false);
            var sw = Stopwatch.StartNew();

            // Основной тест
            for (int i = 0; i < iterations; i++)
            {
                writer.Write(data);
                await writer.FlushAsync(); // ValueTask<FlushResult>
            }

            sw.Stop();
            var finalMemory = GC.GetTotalMemory(false);
            var memoryUsed = finalMemory - initialMemory;

            Console.WriteLine($"📊 {testName}:");
            Console.WriteLine($"   Время: {sw.ElapsedMilliseconds:N0} мс");
            Console.WriteLine($"   Итераций: {iterations:N0}");
            Console.WriteLine($"   Скорость: {iterations * 1000.0 / sw.ElapsedMilliseconds:N0} ops/sec");
            Console.WriteLine($"   Память: {memoryUsed / 1024.0:F1} KB");
            Console.WriteLine($"   Память на операцию: {(double)memoryUsed / iterations:F2} байт");
        }

        // Демонстрация ValueTask паттернов
        public static void DemoValueTaskPatterns()
        {
            Console.WriteLine("\n🎯 Паттерны использования ValueTask:\n");

            // 1. Синхронное завершение
            Console.WriteLine("1. Синхронное завершение:");
            var syncResult = CreateSyncValueTask();
            Console.WriteLine($"   IsCompleted: {syncResult.IsCompleted}");
            Console.WriteLine($"   IsCompletedSuccessfully: {syncResult.IsCompletedSuccessfully}");
            
            // 2. Асинхронное завершение
            Console.WriteLine("\n2. Асинхронное завершение:");
            var asyncResult = CreateAsyncValueTask();
            Console.WriteLine($"   IsCompleted: {asyncResult.IsCompleted}");
            Console.WriteLine($"   IsCompletedSuccessfully: {asyncResult.IsCompletedSuccessfully}");

            // 3. Правильное потребление ValueTask
            Console.WriteLine("\n3. Правильное потребление ValueTask:");
            DemoCorrectValueTaskUsage();
        }

        private static ValueTask<int> CreateSyncValueTask()
        {
            // Синхронное завершение - без аллокации Task
            return new ValueTask<int>(42);
        }

        private static ValueTask<int> CreateAsyncValueTask()
        {
            // Асинхронное завершение - создается Task
            return new ValueTask<int>(Task.FromResult(42));
        }

        private static async void DemoCorrectValueTaskUsage()
        {
            // ✅ Правильно - await сразу
            var result1 = await CreateSyncValueTask();
            Console.WriteLine($"   Результат 1: {result1}");

            var result2 = await CreateAsyncValueTask();
            Console.WriteLine($"   Результат 2: {result2}");

            // ❌ Неправильно - ValueTask нельзя await несколько раз
            var valueTask = CreateSyncValueTask();
            // var r1 = await valueTask; // ОК
            // var r2 = await valueTask; // ❌ Ошибка!

            Console.WriteLine("   ValueTask можно await только ОДИН раз!");
        }

        // Сравнение с имитацией Task-only API
        public static async Task CompareWithTaskOnlyAPI()
        {
            Console.WriteLine("\n🔬 Сравнение: ValueTask vs Task (имитация)\n");

            const int iterations = 50_000;

            // Измеряем ValueTask паттерн (синхронное завершение)
            GC.Collect();
            var initialMemory1 = GC.GetTotalMemory(false);
            var sw1 = Stopwatch.StartNew();

            for (int i = 0; i < iterations; i++)
            {
                await SimulateValueTaskFlush(); // Чаще завершается синхронно
            }

            sw1.Stop();
            var finalMemory1 = GC.GetTotalMemory(false);

            // Измеряем Task паттерн (всегда создает Task)
            GC.Collect();
            var initialMemory2 = GC.GetTotalMemory(false);
            var sw2 = Stopwatch.StartNew();

            for (int i = 0; i < iterations; i++)
            {
                await SimulateTaskOnlyFlush(); // Всегда создает Task
            }

            sw2.Stop();
            var finalMemory2 = GC.GetTotalMemory(false);

            Console.WriteLine($"📊 ValueTask паттерн:");
            Console.WriteLine($"   Время: {sw1.ElapsedMilliseconds} мс");
            Console.WriteLine($"   Память: {(finalMemory1 - initialMemory1) / 1024.0:F1} KB");

            Console.WriteLine($"\n📊 Task-only паттерн:");
            Console.WriteLine($"   Время: {sw2.ElapsedMilliseconds} мс");
            Console.WriteLine($"   Память: {(finalMemory2 - initialMemory2) / 1024.0:F1} KB");

            var memoryDiff = (finalMemory2 - initialMemory2) - (finalMemory1 - initialMemory1);
            var timeDiff = sw2.ElapsedMilliseconds - sw1.ElapsedMilliseconds;

            Console.WriteLine($"\n🎯 Разница:");
            Console.WriteLine($"   Экономия времени: {timeDiff} мс ({(double)timeDiff / sw2.ElapsedMilliseconds * 100:F1}%)");
            Console.WriteLine($"   Экономия памяти: {memoryDiff / 1024.0:F1} KB");
        }

        private static ValueTask SimulateValueTaskFlush()
        {
            // 90% случаев - синхронное завершение (hot path)
            if (Random.Shared.Next(100) < 90)
            {
                return ValueTask.CompletedTask; // Без аллокации
            }
            else
            {
                return new ValueTask(Task.Delay(1)); // Редкий случай
            }
        }

        private static Task SimulateTaskOnlyFlush()
        {
            // Всегда создает Task, даже для мгновенных операций
            if (Random.Shared.Next(100) < 90)
            {
                return Task.CompletedTask; // Все равно аллокация Task (кешированный)
            }
            else
            {
                return Task.Delay(1); // Новая аллокация Task
            }
        }
    }

    internal class Program
    {
        static async Task Main(string[] args)
        {
            Console.WriteLine("💎 ValueTask в System.IO.Pipelines - Демонстрация производительности");
            Console.WriteLine("════════════════════════════════════════════════════════════════════\n");

            try
            {
                // Основная демонстрация с реальным PipeWriter
                await ValueTaskVsTaskDemo.DemoPerformanceDifference();

                Console.WriteLine("\n" + new string('─', 60));

                // Паттерны ValueTask
                ValueTaskVsTaskDemo.DemoValueTaskPatterns();

                Console.WriteLine("\n" + new string('─', 60));

                // Сравнение с Task-only подходом
                await ValueTaskVsTaskDemo.CompareWithTaskOnlyAPI();

                Console.WriteLine("\n🎯 Основные выводы:");
                Console.WriteLine("• ValueTask оптимизирован для hot path в high-performance сценариях");
                Console.WriteLine("• FlushAsync() чаще завершается синхронно = меньше аллокаций");
                Console.WriteLine("• В pipelines это критично из-за частоты вызовов");
                Console.WriteLine("• ValueTask = лучшая производительность + меньше GC pressure");
                Console.WriteLine("• Современные .NET API предпочитают ValueTask для hot paths");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"❌ Ошибка: {ex.Message}");
            }

            Console.WriteLine("\nНажмите любую клавишу...");
            Console.ReadKey();
        }
    }
}