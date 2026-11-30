public class OrderShippedEvent
{
    public Guid EventId { get; set; }
    public Guid OrderId { get; set; }
    public string TrackingNumber { get; set; } = null!;
    public DateTimeOffset ShippedAt { get; set; }
}
