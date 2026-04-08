using System.Diagnostics;
using Newtonsoft.Json;

namespace Simulator.Cli.Services;

public class TelemetryReplayWorker
{
    private readonly ParquetHelper _parquetHelper; 
    private readonly MqttPublisher _publisher;
    private readonly int _interval;
    private const int LOG_MESSAGE_COUNT = 100;
    public TelemetryReplayWorker(ParquetHelper parquetHelper, MqttPublisher publisher, int interval)
    {
        _parquetHelper = parquetHelper;
        _publisher = publisher;
        _interval = interval;
    }

    public async Task RunAsync(CancellationToken cancellationToken = default, int stopAt = -1)
    {
        var stopwatch = new Stopwatch();
        var data = await _parquetHelper.ReadRowsAsync(cancellationToken);

        var messageIndex = 0;
        var target = 0d;
        var elapsed = 0d;
        var remaining = 0d;

        stopwatch.Start();

        foreach(var row in data){
            cancellationToken.ThrowIfCancellationRequested();
            var payload = JsonConvert.SerializeObject(row);
            
            target = messageIndex * _interval;
            elapsed = stopwatch.ElapsedMilliseconds;
            remaining = target - elapsed;

            if (remaining > 0)
                await Task.Delay(TimeSpan.FromMilliseconds(remaining), cancellationToken);
            
            await _publisher.PublishAsync(payload, cancellationToken);
            if ((messageIndex + 1) % LOG_MESSAGE_COUNT == 0)
                Console.WriteLine($"{messageIndex} published at {stopwatch.ElapsedMilliseconds}");

            messageIndex++;
            if (messageIndex == stopAt)
                break;
        }

        stopwatch.Stop();

        Console.WriteLine($"Simulation is complete after {stopwatch.Elapsed} seconds.");

        return;
    }
}