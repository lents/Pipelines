using System;
using System.Buffers;
using System.Diagnostics;
using System.IO;
using System.IO.Pipelines;
using System.Text;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Order;

namespace FileReading
{
    public class FileReadingConfig : ManualConfig
    {
        public FileReadingConfig()
        {
            AddJob(Job.Default
                .WithIterationCount(3)
                .WithWarmupCount(1)
            );

            AddColumn(StatisticColumn.Mean);
            AddColumn(StatisticColumn.StdDev);
            AddColumn(StatisticColumn.Min);
            AddColumn(StatisticColumn.Max);
            AddColumn(BaselineColumn.Default);
            AddColumn(StatisticColumn.Median);

            Orderer = new DefaultOrderer(SummaryOrderPolicy.FastestToSlowest);
        }
    }

    [Config(typeof(FileReadingConfig))]
    [MemoryDiagnoser]
    [ThreadingDiagnoser]
    [MarkdownExporter]
    public class FileReadingBenchmark
    {
        private const int BufferSize = 4096;
        private string _testDataDirectory = "";
        private string _smallFile = "";
        private string _mediumFile = "";
        private string _largeFile = "";

        [Params("Small_1MB", "Medium_10MB", "Large_100MB")]
        public string FileSize { get; set; } = "";

        [GlobalSetup]
        public async Task GlobalSetup()
        {
            _testDataDirectory = Path.Combine(Directory.GetCurrentDirectory(), "BenchmarkTestData");
            Directory.CreateDirectory(_testDataDirectory);

            Console.WriteLine("🚀 Создание тестовых файлов для бенчмарка...");

            _smallFile = await CreateTestFile("small.txt", 1 * 1024 * 1024);
            _mediumFile = await CreateTestFile("medium.txt", 10 * 1024 * 1024);
            _largeFile = await CreateTestFile("large.txt", 100 * 1024 * 1024);

            Console.WriteLine("✅ Тестовые файлы созданы");
        }

        [GlobalCleanup]
        public void GlobalCleanup()
        {
            if (Directory.Exists(_testDataDirectory))
            {
                Directory.Delete(_testDataDirectory, true);
                Console.WriteLine("🧹 Тестовые файлы очищены");
            }
        }

        private async Task<string> CreateTestFile(string fileName, long targetSize)
        {
            var filePath = Path.Combine(_testDataDirectory, fileName);
            
            if (File.Exists(filePath) && new FileInfo(filePath).Length >= targetSize)
            {
                return filePath;
            }

            const string sampleText = "This is a sample line of text for performance testing. It contains various characters and represents typical file content that you might encounter in real-world applications. ";
            var lineBytes = Encoding.UTF8.GetBytes(sampleText + Environment.NewLine);
            
            using var stream = new FileStream(filePath, FileMode.Create, FileAccess.Write, FileShare.None, 
                bufferSize: 64 * 1024);
            
            long bytesWritten = 0;
            while (bytesWritten < targetSize)
            {
                await stream.WriteAsync(lineBytes);
                bytesWritten += lineBytes.Length;
            }

            return filePath;
        }

        private string GetFilePath()
        {
            return FileSize switch
            {
                "Small_1MB" => _smallFile,
                "Medium_10MB" => _mediumFile,
                "Large_100MB" => _largeFile,
                _ => _smallFile
            };
        }

        [Benchmark(Baseline = true)]
        public async Task<FileReadResult> ReadWithStream()
        {
            var filePath = GetFilePath();
            long totalBytes = 0;
            int lineCount = 0;

            using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read, BufferSize);
            using var reader = new StreamReader(stream, Encoding.UTF8, bufferSize: BufferSize);

            string? line;
            while ((line = await reader.ReadLineAsync()) != null)
            {
                totalBytes += Encoding.UTF8.GetByteCount(line);
                lineCount++;
            }

            return new FileReadResult(totalBytes, lineCount);
        }

        [Benchmark]
        public async Task<FileReadResult> ReadWithArrayPool()
        {
            var filePath = GetFilePath();
            long totalBytes = 0;
            int lineCount = 0;

            var arrayPool = ArrayPool<byte>.Shared;
            var buffer = arrayPool.Rent(BufferSize);

            try
            {
                using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read, BufferSize);
                
                int carryOverLength = 0;
                
                int bytesRead;
                while ((bytesRead = await stream.ReadAsync(buffer.AsMemory(carryOverLength, buffer.Length - carryOverLength))) > 0)
                {
                    var totalAvailable = carryOverLength + bytesRead;
                    var span = buffer.AsSpan(0, totalAvailable);
                    int processed = 0;

                    while (processed < span.Length)
                    {
                        var remaining = span.Slice(processed);
                        var newlineIndex = remaining.IndexOf((byte)'\n');

                        if (newlineIndex == -1)
                        {
                            break;
                        }

                        var lineLength = newlineIndex;
                        
                        if (lineLength > 0 && remaining[lineLength - 1] == (byte)'\r')
                            lineLength--;

                        if (lineLength > 0)
                        {
                            totalBytes += lineLength;
                            lineCount++;
                        }

                        processed += newlineIndex + 1;
                    }

                    carryOverLength = span.Length - processed;
                    if (carryOverLength > 0 && processed > 0)
                    {
                        span.Slice(processed, carryOverLength).CopyTo(buffer);
                    }

                    if (carryOverLength > buffer.Length / 2)
                    {
                        var newBuffer = arrayPool.Rent(buffer.Length * 2);
                        buffer.AsSpan(0, carryOverLength).CopyTo(newBuffer);
                        arrayPool.Return(buffer);
                        buffer = newBuffer;
                    }
                }

                if (carryOverLength > 0)
                {
                    var lastLineLength = carryOverLength;
                    
                    if (lastLineLength > 0 && buffer[lastLineLength - 1] == (byte)'\r')
                        lastLineLength--;
                    
                    if (lastLineLength > 0)
                    {
                        totalBytes += lastLineLength;
                        lineCount++;
                    }
                }
            }
            finally
            {
                arrayPool.Return(buffer);
            }

            return new FileReadResult(totalBytes, lineCount);
        }

        [Benchmark]
        public async Task<FileReadResult> ReadWithPipelines()
        {
            var filePath = GetFilePath();

            using var stream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read);

            // Оптимизированные настройки Pipe
            var pipeOptions = new PipeOptions(
               // pauseWriterThreshold: 1024 * 1024,    // 1MB
               // resumeWriterThreshold: 512 * 1024,    // 512KB
               // minimumSegmentSize: 16384,            // 16KB сегменты
                useSynchronizationContext: false
            );

            var pipe = new Pipe(pipeOptions);

            // Задача для записи в Pipe
            var writing = FillPipeAsync(stream, pipe.Writer);

            // Задача для чтения из Pipe с возвратом результатов
            var readingResult = await ReadPipeAsync(pipe.Reader);

            await writing; // Убеждаемся, что запись завершена

            return new FileReadResult(readingResult.TotalBytes, readingResult.LineCount);
        }

        private static async Task FillPipeAsync(Stream stream, PipeWriter writer)
        {
            while (true)
            {
                Memory<byte> memory = writer.GetMemory();

                int bytesRead = await stream.ReadAsync(memory);
                if (bytesRead == 0)
                {
                    break;
                }

                writer.Advance(bytesRead);

                FlushResult result = await writer.FlushAsync();

                if (result.IsCompleted)
                {
                    break;
                }
            }

            await writer.CompleteAsync();
        }

        private static async Task<FileReadResult> ReadPipeAsync(PipeReader reader)
        {
            long totalBytes = 0;
            int lineCount = 0;

            while (true)
            {
                ReadResult result = await reader.ReadAsync();
                ReadOnlySequence<byte> buffer = result.Buffer;

                var position = ProcessBuffer(buffer, totalBytes, lineCount, out totalBytes, out lineCount);

                reader.AdvanceTo(position, buffer.End);

                if (result.IsCompleted)
                {
                    break;
                }
            }

            await reader.CompleteAsync();
            return new FileReadResult(totalBytes, lineCount);
        }

        private static SequencePosition ProcessBuffer(
            ReadOnlySequence<byte> buffer,
            long currentTotalBytes,
            int currentLineCount,
            out long newTotalBytes,
            out int newLineCount)
        {
            var reader = new SequenceReader<byte>(buffer);
            long totalBytes = currentTotalBytes;
            int lineCount = currentLineCount;

            while (!reader.End)
            {
                if (reader.TryReadTo(out ReadOnlySequence<byte> line, (byte)'\n'))
                {
                    var lineLength = (int)line.Length;

                    if (lineLength > 0 && line.Slice(lineLength - 1, 1).FirstSpan[0] == (byte)'\r')
                        lineLength--;

                    if (lineLength > 0)
                    {
                        totalBytes += lineLength;
                        lineCount++;
                    }
                }
                else
                {
                    break;
                }
            }

            newTotalBytes = totalBytes;
            newLineCount = lineCount;
            return reader.Position;
        }
        private static SequencePosition ProcessLinesDirectly(
            ReadOnlySequence<byte> buffer, 
            ref long totalBytes, 
            ref int lineCount)
        {
            var reader = new SequenceReader<byte>(buffer);
            var consumed = reader.Position;

            while (!reader.End)
            {
                if (reader.TryReadTo(out ReadOnlySequence<byte> line, (byte)'\n'))
                {
                    var lineLength = (int)line.Length;
                    
                    if (lineLength > 0 && line.Slice(lineLength - 1, 1).FirstSpan[0] == (byte)'\r')
                        lineLength--;
                    
                    if (lineLength > 0)
                    {
                        totalBytes += lineLength;
                        lineCount++;
                    }
                    
                    consumed = reader.Position;
                }
                else
                {
                    break;
                }
            }

            return consumed;
        }

        [Benchmark]
        public Task<FileReadResult> ReadWithMemoryMappedFile()
        {
            var filePath = GetFilePath();
            long totalBytes = 0;
            int lineCount = 0;

            using var fileStream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read);
            using var mmf = System.IO.MemoryMappedFiles.MemoryMappedFile.CreateFromFile(
                fileStream, null, 0, System.IO.MemoryMappedFiles.MemoryMappedFileAccess.Read, HandleInheritability.None, false);
            using var accessor = mmf.CreateViewAccessor(0, 0, System.IO.MemoryMappedFiles.MemoryMappedFileAccess.Read);

            var fileSize = fileStream.Length;
            var buffer = new byte[BufferSize];
            long position = 0;
            var leftOver = new System.Collections.Generic.List<byte>();

            while (position < fileSize)
            {
                var bytesToRead = (int)Math.Min(BufferSize, fileSize - position);
                accessor.ReadArray(position, buffer, 0, bytesToRead);

                var allBytes = new System.Collections.Generic.List<byte>(leftOver.Count + bytesToRead);
                allBytes.AddRange(leftOver);
                allBytes.AddRange(new ArraySegment<byte>(buffer, 0, bytesToRead));

                var text = Encoding.UTF8.GetString(allBytes.ToArray());
                var lines = text.Split('\n');

                leftOver.Clear();

                int linesToProcess = lines.Length;
                if (position + bytesToRead < fileSize && !text.EndsWith('\n'))
                {
                    linesToProcess--;
                    if (lines.Length > 0)
                    {
                        leftOver.AddRange(Encoding.UTF8.GetBytes(lines[^1]));
                    }
                }

                for (int i = 0; i < linesToProcess; i++)
                {
                    if (!string.IsNullOrEmpty(lines[i].TrimEnd('\r')))
                    {
                        totalBytes += Encoding.UTF8.GetByteCount(lines[i].TrimEnd('\r'));
                        lineCount++;
                    }
                }

                position += bytesToRead;
            }

            if (leftOver.Count > 0)
            {
                var finalText = Encoding.UTF8.GetString(leftOver.ToArray()).Trim();
                if (!string.IsNullOrEmpty(finalText))
                {
                    totalBytes += Encoding.UTF8.GetByteCount(finalText);
                    lineCount++;
                }
            }

            return Task.FromResult(new FileReadResult(totalBytes, lineCount));
        }
    }

    public record FileReadResult(long TotalBytes, int LineCount);

    internal class Program
    {
        static async Task Main(string[] args)
        {
            Console.WriteLine("🚀 Professional File Reading Benchmark using BenchmarkDotNet");
            Console.WriteLine("═══════════════════════════════════════════════════════════");
            
            if (args.Length > 0 && args[0] == "--benchmark")
            {
                Console.WriteLine("🔥 Запускаем профессиональный бенчмарк...");
                Console.WriteLine("⏳ Это займет несколько минут для получения точных результатов...\n");
                
                BenchmarkRunner.Run<FileReadingBenchmark>();
            }
            else
            {
                Console.WriteLine("📝 Демонстрационный запуск (для полного бенчмарка запустите с --benchmark)");
                Console.WriteLine("─────────────────────────────────────────────────────────────────────");
                
                await RunDemoComparison();
                
                Console.WriteLine("\n🎯 Для запуска полного профессионального бенчмарка:");
                Console.WriteLine("   dotnet run --configuration Release -- --benchmark");
                Console.WriteLine("\n💡 Полный бенчмарк включает:");
                Console.WriteLine("   • Прогревочные запуски");
                Console.WriteLine("   • Множественные итерации");
                Console.WriteLine("   • Статистический анализ");
                Console.WriteLine("   • Измерение аллокаций памяти");
                Console.WriteLine("   • Экспорт результатов в различные форматы");
            }

            Console.WriteLine("\nНажмите любую клавишу для завершения...");
            Console.ReadKey();
        }

        private static async Task RunDemoComparison()
        {
            var benchmark = new FileReadingBenchmark();
            await benchmark.GlobalSetup();

            Console.WriteLine("🔄 Тестирование методов на файле 10MB...\n");

            benchmark.FileSize = "Medium_10MB";

            try
            {
                var sw = Stopwatch.StartNew();
                var streamResult = await benchmark.ReadWithStream();
                sw.Stop();
                Console.WriteLine($"📖 Stream:              {sw.ElapsedMilliseconds:N0} мс | {streamResult.LineCount:N0} строк | {streamResult.TotalBytes / 1024:N0} KB");

                sw.Restart();
                var arrayResult = await benchmark.ReadWithArrayPool();
                sw.Stop();
                Console.WriteLine($"🔧 ArrayPool:           {sw.ElapsedMilliseconds:N0} мс | {arrayResult.LineCount:N0} строк | {arrayResult.TotalBytes / 1024:N0} KB");

                sw.Restart();
                var pipeResult = await benchmark.ReadWithPipelines();
                sw.Stop();
                Console.WriteLine($"🚀 Pipelines:           {sw.ElapsedMilliseconds:N0} мс | {pipeResult.LineCount:N0} строк | {pipeResult.TotalBytes / 1024:N0} KB");

                sw.Restart();
                var mmfResult = await benchmark.ReadWithMemoryMappedFile();
                sw.Stop();
                Console.WriteLine($"🗺️  Memory-Mapped Files: {sw.ElapsedMilliseconds:N0} мс | {mmfResult.LineCount:N0} строк | {mmfResult.TotalBytes / 1024:N0} KB");
            }
            finally
            {
                benchmark.GlobalCleanup();
            }

            Console.WriteLine("\n⚠️  Примечание: Это демонстрационные результаты. Для точных измерений используйте --benchmark");
        }
    }
}
