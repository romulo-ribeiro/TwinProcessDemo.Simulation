namespace Simulator.Cli;

public class MqttOptions{
    public required string Host { get; set; }
    public required int Port { get; set; }
    public required string Topic { get; set; }
    public required string ClientId { get; set; }
}