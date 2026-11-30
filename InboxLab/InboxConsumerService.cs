using System.Text;
using System.Text.Json;

public class InboxConsumerService : BackgroundService
{
    private readonly RabbitConsumer _consumer;
    private readonly InboxProcessor _processor;
    private const int MaxAttempts = 3; // после 3 попыток отправляем в DLQ

    public InboxConsumerService(RabbitConsumer consumer, InboxProcessor processor)
        => (_consumer, _processor) = (consumer, processor);

    public static readonly JsonSerializerOptions Options = new()
    {
        PropertyNameCaseInsensitive = true
    };

    protected override Task ExecuteAsync(CancellationToken ct)
    {
        _consumer.Start(async ea =>
        {
            var type = ea.BasicProperties?.Type ?? "unknown";
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());
            Guid? extractedEventId = null;

            try
            {
                // Проверяем читаемость JSON и извлекаем eventId
                using (var doc = JsonDocument.Parse(json))
                {
                    if (doc.RootElement.TryGetProperty("eventId", out var idProp) && idProp.TryGetGuid(out var parsedId))
                        extractedEventId = parsedId;
                }

                if (extractedEventId is null || extractedEventId == Guid.Empty)
                {
                    Console.WriteLine("[inbox] нечитаемый payload или отсутствует eventId -> сразу в DLQ");
                    _consumer.Nack(ea.DeliveryTag, requeue: false);
                    return;
                }

                if (type == "order.created")
                {
                    var evt = JsonSerializer.Deserialize<OrderCreatedEvent>(json, Options)
                              ?? throw new JsonException("Не удалось десериализовать OrderCreatedEvent");
                    await _processor.ProcessOrderCreatedAsync(evt.EventId, type, evt, ct);
                }
                else if (type == "order.shipped")
                {
                    var evt = JsonSerializer.Deserialize<OrderShippedEvent>(json, Options)
                              ?? throw new JsonException("Не удалось десериализовать OrderShippedEvent");
                    await _processor.ProcessOrderShippedAsync(evt.EventId, type, evt, ct);
                }
                else
                {
                    Console.WriteLine($"[inbox] неизвестный тип события '{type}' -> в DLQ");
                    _consumer.Nack(ea.DeliveryTag, requeue: false);
                    return;
                }

                _consumer.Ack(ea.DeliveryTag);
            }
            catch (JsonException jex)
            {
                Console.WriteLine($"[inbox] битый JSON ({jex.Message}) -> сразу в DLQ");
                _consumer.Nack(ea.DeliveryTag, requeue: false);
            }
            catch (Exception ex)
            {
                if (extractedEventId is Guid msgId)
                {
                    var attempt = await _processor.RegisterFailureAsync(msgId, ex.Message, ct);
                    if (attempt >= MaxAttempts)
                    {
                        Console.WriteLine($"[inbox] ошибка обработки {msgId} (попытка {attempt}/{MaxAttempts}): {ex.Message} -> отправлено в DLQ");
                        _consumer.Nack(ea.DeliveryTag, requeue: false);
                    }
                    else
                    {
                        Console.WriteLine($"[inbox] ошибка обработки {msgId} (попытка {attempt}/{MaxAttempts}): {ex.Message} -> requeue");
                        _consumer.Nack(ea.DeliveryTag, requeue: true);
                    }
                }
                else
                {
                    Console.WriteLine($"[inbox] критическая ошибка без eventId: {ex.Message} -> в DLQ");
                    _consumer.Nack(ea.DeliveryTag, requeue: false);
                }
            }
        });

        return Task.CompletedTask;
    }
}
