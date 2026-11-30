using Dapper;
using Npgsql;

public class DbInitializer : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public DbInitializer(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        CREATE SCHEMA IF NOT EXISTS inbox;

        CREATE TABLE IF NOT EXISTS inbox.inbox_messages (
            message_id   uuid PRIMARY KEY,
            type         text NOT NULL,
            processed_at timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS inbox.orders (
            id           uuid PRIMARY KEY,
            customer     text NOT NULL,
            amount       numeric(10,2) NOT NULL,
            status       text NOT NULL,
            processed_at timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS inbox.shipments (
            order_id        uuid PRIMARY KEY,
            tracking_number text NOT NULL,
            shipped_at      timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS inbox.delivery_attempts (
            message_id   uuid PRIMARY KEY,
            attempts     int NOT NULL DEFAULT 0,
            last_error   text,
            updated_at   timestamptz NOT NULL DEFAULT now()
        );
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await conn.ExecuteAsync(Sql);
        Console.WriteLine("[db] схема inbox обновлена (shipments + delivery_attempts)");
    }
}
