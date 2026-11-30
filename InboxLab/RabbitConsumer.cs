using System.Text;
using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

public class RabbitConsumer : IDisposable
{
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public RabbitConsumer(IConfiguration config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMq:Host"] ?? "localhost",
            UserName = config["RabbitMq:UserName"] ?? "rabbit",
            Password = config["RabbitMq:Password"] ?? "rabbit",
            AutomaticRecoveryEnabled = true,
            DispatchConsumersAsync = true
        };

        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        // 1. Объявляем Dead-Letter Queue (DLQ)
        _channel.QueueDeclare(
            queue: "orders.events.dlq",
            durable: true,
            exclusive: false,
            autoDelete: false);

        // 2. Объявляем основную очередь с маршрутизацией отклонённых (requeue: false) сообщений в DLQ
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

        _channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);
    }

    public void Start(Func<BasicDeliverEventArgs, Task> onMessage)
    {
        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) => await onMessage(ea);
        _channel.BasicConsume(
            queue: "orders.events",
            autoAck: false,
            consumer: consumer);
    }

    public void Ack(ulong deliveryTag)
        => _channel.BasicAck(deliveryTag, multiple: false);

    public void Nack(ulong deliveryTag, bool requeue)
        => _channel.BasicNack(deliveryTag, multiple: false, requeue: requeue);

    public void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
    }
}
