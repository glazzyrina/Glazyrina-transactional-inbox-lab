using System.Text;
using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;

public class RabbitPublisher : IDisposable
{
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public RabbitPublisher(IConfiguration config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMq:Host"] ?? "localhost",
            UserName = config["RabbitMq:UserName"] ?? "rabbit",
            Password = config["RabbitMq:Password"] ?? "rabbit"
        };
        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        _channel.QueueDeclare(
            queue: "orders.events.dlq",
            durable: true,
            exclusive: false,
            autoDelete: false);

        var args = new Dictionary<string, object>
        {
            ["x-dead-letter-exchange"] = "",
            ["x-dead-letter-routing-key"] = "orders.events.dlq"
        };

        _channel.QueueDeclare(
            queue: "orders.events",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: args);
    }

    public void Publish(string type, string json)
    {
        var props = _channel.CreateBasicProperties();
        props.Persistent = true;
        props.Type = type;

        _channel.BasicPublish(
            exchange: "",
            routingKey: "orders.events",
            basicProperties: props,
            body: Encoding.UTF8.GetBytes(json));
    }

    public void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
    }
}

