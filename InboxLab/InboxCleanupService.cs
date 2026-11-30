using Dapper;

public class InboxCleanupService : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public InboxCleanupService(DbConnectionFactory factory) => _factory = factory;

    private const string CleanupSql = """
        DELETE FROM inbox.inbox_messages
        WHERE processed_at < now() - interval '24 hours';
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Task.Delay(5000, ct);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = _factory.Create();
                var deleted = await conn.ExecuteAsync(new CommandDefinition(CleanupSql, cancellationToken: ct));
                Console.WriteLine($"[inbox-cleanup] удалено старых записей inbox (> 24ч): {deleted}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[inbox-cleanup] ошибка: {ex.Message}");
            }

            await Task.Delay(TimeSpan.FromHours(1), ct);
        }
    }
}
