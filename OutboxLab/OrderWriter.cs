using Dapper;
using Npgsql;

public class OrderWriter
{
    private readonly DbConnectionFactory _factory;

    public OrderWriter(DbConnectionFactory factory) => _factory = factory;

    private const string CreateSql = """
        INSERT INTO orders (id, customer, amount, status)
        VALUES (@Id, @Customer, @Amount, 'created')
        ON CONFLICT (id) DO NOTHING;

        INSERT INTO outbox_messages (id, order_id, type, payload)
        VALUES (
            @EventId,
            @Id,
            'order.created',
            jsonb_build_object(
                'eventId',   @EventId,
                'orderId',   @Id,
                'customer',  @Customer,
                'amount',    @Amount,
                'createdAt', now()
            )
        )
        ON CONFLICT (order_id) DO NOTHING;
        """;

    private const string ShipSql = """
        UPDATE orders SET status = 'shipped' WHERE id = @Id;

        INSERT INTO outbox_messages (id, type, payload)
        VALUES (
            @ShipEventId,
            'order.shipped',
            jsonb_build_object(
                'eventId',        @ShipEventId,
                'orderId',        @Id,
                'trackingNumber', @TrackingNumber,
                'shippedAt',      now()
            )
        );
        """;

    public async Task CreateOrderAsync(string customer, decimal amount, CancellationToken ct = default, Guid? customOrderId = null)
    {
        var orderId = customOrderId ?? Guid.NewGuid();
        var eventId = Guid.NewGuid();

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(new CommandDefinition(
            CreateSql,
            new { Id = orderId, EventId = eventId, Customer = customer, Amount = amount },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);

        // Задание 3: через 10 секунд после создания заказа публикуем событие order.shipped
        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(10), ct);
                var shipEventId = Guid.NewGuid();
                var tracking = $"TRK-{Random.Shared.Next(10000, 99999)}";

                await using var shipConn = _factory.Create();
                await using var shipTx = await shipConn.BeginTransactionAsync(ct);

                await shipConn.ExecuteAsync(new CommandDefinition(
                    ShipSql,
                    new { Id = orderId, ShipEventId = shipEventId, TrackingNumber = tracking },
                    transaction: shipTx,
                    cancellationToken: ct));

                await shipTx.CommitAsync(ct);
                Console.WriteLine($"[generator] заказ {orderId} отгружен ({tracking}) + событие order.shipped в outbox");
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                Console.WriteLine($"[generator] ошибка отгрузки {orderId}: {ex.Message}");
            }
        }, ct);
    }
}
