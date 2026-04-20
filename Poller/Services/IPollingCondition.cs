using Poller.Extensions;

namespace Poller.Services
{
    // Abstractions/IPollingCondition.cs
    public interface IPollingCondition<TResponseData>
    {
        bool IsComplete(TResponseData response);
        bool IsFailed(TResponseData response);
    }

    public class PaymentPollingCondition : IPollingCondition<PaymentPollingResponse>
    {
        public bool IsComplete(PaymentPollingResponse response)
        {
            return response.Status == "COMPLETED" || response.Status == "SUCCESS";
        }

        public bool IsFailed(PaymentPollingResponse response)
        {
            return response.Status == "FAILED" || response.Status == "DECLINED" || response.Status == "ERROR";
        }
    }

}
