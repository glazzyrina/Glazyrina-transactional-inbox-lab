using Dapper;
using Npgsql;

public class InboxProcessor
{
    private readonly DbConnectionFactory _factory;

    public InboxProcessor(DbConnectionFactory factory) => _factory = factory;

    private const string MarkSql = """
        INSERT INTO inbox.inbox_messages (message_id, type)
        VALUES (@MessageId, @Type)
        ON CONFLICT (message_id) DO NOTHING;
        """;

    private const string WorkCreatedSql = """
        INSERT INTO inbox.orders (id, customer, amount, status)
        VALUES (@OrderId, @Customer, @Amount, 'processed');
        """;

    private const string WorkShippedSql = """
        INSERT INTO inbox.shipments (order_id, tracking_number, shipped_at)
        VALUES (@OrderId, @TrackingNumber, @ShippedAt);

        UPDATE inbox.orders SET status = 'shipped' WHERE id = @OrderId;
        """;

    private const string IncrementAttemptSql = """
        INSERT INTO inbox.delivery_attempts (message_id, attempts, last_error, updated_at)
        VALUES (@MessageId, 1, @Error, now())
        ON CONFLICT (message_id) DO UPDATE
        SET attempts = inbox.delivery_attempts.attempts + 1,
            last_error = @Error,
            updated_at = now()
        RETURNING attempts;
        """;

    private const string ClearAttemptsSql = """
        DELETE FROM inbox.delivery_attempts WHERE message_id = @MessageId;
        """;

    // Обработчик 1:
    public async Task<bool> ProcessOrderCreatedAsync(
        Guid messageId, string type, OrderCreatedEvent evt,
        CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var inserted = await conn.ExecuteAsync(new CommandDefinition(
            MarkSql,
            new { MessageId = messageId, Type = type },
            transaction: tx,
            cancellationToken: ct));

        if (inserted == 0)
        {
            await tx.CommitAsync(ct);
            Console.WriteLine($"[inbox] дубликат {messageId} (order.created) — пропущен");
            return false;
        }

        await conn.ExecuteAsync(new CommandDefinition(
            WorkCreatedSql,
            new { evt.OrderId, evt.Customer, evt.Amount },
            transaction: tx,
            cancellationToken: ct));

        await conn.ExecuteAsync(new CommandDefinition(
            ClearAttemptsSql,
            new { MessageId = messageId },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
        Console.WriteLine($"[inbox] обработано {messageId} (заказ {evt.OrderId}, {evt.Customer})");
        return true;
    }

    // Обработчик 2 (Задание 3):
    public async Task<bool> ProcessOrderShippedAsync(
        Guid messageId, string type, OrderShippedEvent evt,
        CancellationToken ct = default)
    {
        if (evt.TrackingNumber == "FAIL")
            throw new InvalidOperationException("Имитация ошибки обработки отгрузки (TrackingNumber = FAIL)");

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var inserted = await conn.ExecuteAsync(new CommandDefinition(
            MarkSql,
            new { MessageId = messageId, Type = type },
            transaction: tx,
            cancellationToken: ct));

        if (inserted == 0)
        {
            await tx.CommitAsync(ct);
            Console.WriteLine($"[inbox] дубликат {messageId} (order.shipped) — пропущен");
            return false;
        }

        await conn.ExecuteAsync(new CommandDefinition(
            WorkShippedSql,
            new { evt.OrderId, evt.TrackingNumber, evt.ShippedAt },
            transaction: tx,
            cancellationToken: ct));

        await conn.ExecuteAsync(new CommandDefinition(
            ClearAttemptsSql,
            new { MessageId = messageId },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
        Console.WriteLine($"[inbox] обработана отгрузка {messageId} (заказ {evt.OrderId}, трек {evt.TrackingNumber})");
        return true;
    }

    // Подсчёт неудачных попыток для DLQ (Задание 1)
    public async Task<int> RegisterFailureAsync(Guid messageId, string error, CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        return await conn.ExecuteScalarAsync<int>(new CommandDefinition(
            IncrementAttemptSql,
            new { MessageId = messageId, Error = error },
            cancellationToken: ct));
    }
}
