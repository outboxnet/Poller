namespace Poller
{
    // Domain/Models/PollingRequest.cs
    public class PollingRequest<TRequestData, TResponseData>
    {
        public Guid Id { get; set; }
        public TRequestData RequestData { get; set; }
        public DateTime CreatedAt { get; set; }
        public PollingConfiguration Configuration { get; set; }
        public PollingStatus Status { get; set; }
        public List<PollingAttempt> Attempts { get; set; } = new();
        public TResponseData Result { get; set; }
        public string FailureReason { get; set; }
    }
}
