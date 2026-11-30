public class OrderCreatedEvent
{
    public Guid EventId { get; set; }
    public Guid OrderId { get; set; }
    public string Customer { get; set; } = null!;
    public decimal Amount { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}
