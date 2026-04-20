using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Poller.Models
{
    // Models/PollingResult.cs
    public class PollingResult<TResponseData>
    {
        public bool IsSuccess { get; set; }
        public TResponseData Data { get; set; }
        public string ErrorMessage { get; set; }
        public bool ShouldContinue { get; set; } = true;

        public static PollingResult<TResponseData> Success(TResponseData data, bool shouldContinue = false)
            => new() { IsSuccess = true, Data = data, ShouldContinue = shouldContinue };

        public static PollingResult<TResponseData> Failure(string errorMessage, bool shouldContinue = true)
            => new() { IsSuccess = false, ErrorMessage = errorMessage, ShouldContinue = shouldContinue };

        public static PollingResult<TResponseData> Complete(TResponseData data)
            => new() { IsSuccess = true, Data = data, ShouldContinue = false };
    }
}
