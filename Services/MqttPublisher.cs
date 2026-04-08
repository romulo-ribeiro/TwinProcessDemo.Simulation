
using MQTTnet;

namespace Simulator.Cli.Services;

public class MqttPublisher(MqttOptions options) : IAsyncDisposable
{
    private readonly MqttOptions _options = options;
    private IMqttClient? client;

    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        if (client is null)
        {
            var mqttClientFactory = new MqttClientFactory();
            client = mqttClientFactory.CreateMqttClient();
        }

        if (client.IsConnected)
            return;

        var mqttOptions = new MqttClientOptionsBuilder()
            .WithTcpServer(_options.Host, _options.Port)
            .WithClientId(_options.ClientId)
            .Build();

        var connectedResult = await client.ConnectAsync(mqttOptions, cancellationToken);
        Console.WriteLine(connectedResult.ResultCode.ToString());
    }

    public async Task DisconnectAsync(CancellationToken cancellationToken = default)
    {
        if (client is null || !client.IsConnected)
            return;
            
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    public async Task PublishAsync(string payload, CancellationToken cancellationToken = default)
    {
        if (client is null || !client.IsConnected)
        {
            await ConnectAsync(cancellationToken);
        }

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(_options.Topic)
            .WithPayload(payload)
            .Build();

        await client!.PublishAsync(message);
    }

    public async ValueTask DisposeAsync()
    {
        await DisconnectAsync();
    }
}