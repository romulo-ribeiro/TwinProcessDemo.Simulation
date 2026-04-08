using System.Text;
using Simulator.Cli;
using Simulator.Cli.Services;

var datasetPath = "../../../data/prepared/fault_free_training.parquet";
var intervalMs = 100;
var stopAt = -1;

for (var i = 0; i < args.Length; i++)
{
    switch(args[i])
    {
        case "--interval-ms":
            _ = int.TryParse(args[++i], out intervalMs);
            break;

        case "--stop-at":
            _ = int.TryParse(args[++i], out stopAt);
            break;
        
        case "--dataset-path":
            datasetPath = args[++i];
            break;
    }
    if (intervalMs <= 0 || stopAt == 0 || stopAt < -1){
        Console.WriteLine("One or more invalid arguments.");
        return;
    }
}

var startingMessage = new StringBuilder();

startingMessage.AppendLine("Starting TEP Simulator CLI");
if (intervalMs != 100){
    startingMessage.AppendLine($"Interval set to: {intervalMs} ms.");
}
else if (stopAt != -1){
    startingMessage.AppendLine($"Set to stop after: {stopAt} rows.");
}
else
{
    startingMessage.AppendLine("Using default parameters.");
}

Console.WriteLine(startingMessage);

using var cts = new CancellationTokenSource();

Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    cts.Cancel();
};

var mqttOptions = new MqttOptions {
    Host = "127.0.0.1",
    Port = 1883,
    Topic = "twinprocess/telemetry/raw",
    ClientId = Guid.NewGuid().ToString()
};

var mqttPublisher = new MqttPublisher(mqttOptions);
try
{
    await mqttPublisher.ConnectAsync(cts.Token);

    var parquetHelper = new ParquetHelper(datasetPath);

    var telemetryWorker = new TelemetryReplayWorker(parquetHelper,  mqttPublisher, intervalMs);

    await telemetryWorker.RunAsync(cts.Token, stopAt);
}
catch (OperationCanceledException)
{
    Console.WriteLine("Simulation cancelled.");
}
finally
{
    await mqttPublisher.DisconnectAsync(CancellationToken.None);
}