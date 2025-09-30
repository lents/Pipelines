using System.Buffers;
using System.IO.Pipelines;

namespace PipelineOptions
{
    internal class Program
    {
        static void Main(string[] args)
        {
            var options = new PipeOptions(
                pool: MemoryPool<byte>.Shared,       // Использование общего пула памяти
                readerScheduler: PipeScheduler.ThreadPool, // Использование ThreadPool для читателя
                writerScheduler: PipeScheduler.ThreadPool, // Использование ThreadPool для писателя
                pauseWriterThreshold: 65536,         // Пауза, если буфер больше 64 КБ
                resumeWriterThreshold: 32768,        // Возобновление, если буфер меньше 32 КБ
                minimumSegmentSize: 4096,            // Минимальный размер сегмента 4 КБ
                useSynchronizationContext: false     // Не использовать SynchronizationContext
            );

            var pipeWithOptions = new Pipe(options);

            Console.WriteLine("\nPipe с кастомными опциями успешно создан.");
            Console.WriteLine($"PauseWriterThreshold: {options.PauseWriterThreshold}");
            Console.WriteLine($"ResumeWriterThreshold: {options.ResumeWriterThreshold}");
            Console.WriteLine($"MinimumSegmentSize: {options.MinimumSegmentSize}");
            Console.WriteLine($"UseSynchronizationContext: {options.UseSynchronizationContext}");

        }
    }
}
