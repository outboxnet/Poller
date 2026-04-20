using Microsoft.Extensions.Logging;
using Poller.Models;
using Poller.Services;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http.Json;
using System.Text;
using System.Threading.Tasks;

namespace Poller.Extensions
{
    public class PaymentPollingRequest
    {
        public string TransactionId { get; set; }
        public string PaymentGateway { get; set; }
    }

    public class PaymentPollingResponse
    {
        public string Status { get; set; }
        public string TransactionId { get; set; }
        public decimal Amount { get; set; }
    }

    public static class DomainMetricsExtensions
    {
        public static void RecordPaymentMetrics(
            this IPollingMetricsTracker tracker,
            string transactionId,
            decimal amount,
            string currency,
            int retryCount,
            TimeSpan processingTime)
        {
            tracker.RecordDomainMetric("PaymentPolling", "PaymentAmount",
                new Dictionary<string, double>
                {
                    ["Amount"] = (double)amount,
                    ["RetryCount"] = retryCount,
                    ["ProcessingTime"] = processingTime.TotalSeconds
                });

            tracker.RecordDomainMetricWithDimensions("PaymentPolling", "PaymentValue", (double)amount,
                new Dictionary<string, string>
                {
                    ["Currency"] = currency,
                    ["TransactionSize"] = amount > 1000 ? "Large" : "Small"
                });

            tracker.TrackDomainEvent("PaymentPolling", "PaymentProcessed",
                new Dictionary<string, string>
                {
                    ["TransactionId"] = transactionId,
                    ["Currency"] = currency
                });
        }
    }

    // Example usage in polling strategy
    public class PaymentPollingStrategy : IPollingStrategy<PaymentPollingRequest, PaymentPollingResponse>
    {
        private readonly HttpClient _httpClient;
        private readonly IPollingMetricsTracker _metricsTracker;
        private readonly ILogger<PaymentPollingStrategy> _logger;

        public PaymentPollingStrategy(
            HttpClient httpClient,
            IPollingMetricsTracker metricsTracker,
            ILogger<PaymentPollingStrategy> logger)
        {
            _httpClient = httpClient;
            _metricsTracker = metricsTracker;
            _logger = logger;
        }

        public async Task<PollingResult<PaymentPollingResponse>> PollAsync(
            PaymentPollingRequest request,
            CancellationToken cancellationToken)
        {
            var startTime = DateTime.UtcNow;

            try
            {
                // Track domain-specific metric before polling
                _metricsTracker.RecordDomainMetric("PaymentPolling", "GatewayCall",
                    new Dictionary<string, double> { ["RequestSize"] = 1 });

                var response = await _httpClient.GetAsync(
                    $"https://payment-gateway.com/api/status/{request.TransactionId}",
                    cancellationToken);

                var duration = DateTime.UtcNow - startTime;

                if (!response.IsSuccessStatusCode)
                {
                    // Track failure metrics
                    _metricsTracker.RecordDomainMetricWithDimensions("PaymentPolling", "GatewayError",
                        (int)response.StatusCode,
                        new Dictionary<string, string>
                        {
                            ["ErrorType"] = "HttpError",
                            ["TransactionId"] = request.TransactionId
                        });

                    return PollingResult<PaymentPollingResponse>.Failure($"HTTP {response.StatusCode}");
                }

                var paymentStatus = await response.Content.ReadFromJsonAsync<PaymentPollingResponse>(cancellationToken: cancellationToken);

                // Track business metrics
                _metricsTracker.RecordDomainMetric("PaymentPolling", "PaymentStatus",
                    new Dictionary<string, double>
                    {
                        ["StatusValue"] = GetStatusValue(paymentStatus.Status),
                        ["ResponseTime"] = duration.TotalSeconds
                    });

                _metricsTracker.TrackDomainEvent("PaymentPolling", "GatewayResponse",
                    new Dictionary<string, string>
                    {
                        ["TransactionId"] = request.TransactionId,
                        ["Status"] = paymentStatus.Status,
                        ["Gateway"] = request.PaymentGateway
                    });

                if (paymentStatus.Status == "PROCESSING")
                {
                    return PollingResult<PaymentPollingResponse>.Success(paymentStatus, shouldContinue: true);
                }

                return PollingResult<PaymentPollingResponse>.Complete(paymentStatus);
            }
            catch (Exception ex)
            {
                var duration = DateTime.UtcNow - startTime;

                // Track exception metrics
                _metricsTracker.RecordDomainMetricWithDimensions("PaymentPolling", "ExceptionOccurred", duration.TotalSeconds,
                    new Dictionary<string, string>
                    {
                        ["ExceptionType"] = ex.GetType().Name,
                        ["TransactionId"] = request.TransactionId
                    });

                _logger.LogWarning(ex, "Error polling payment {TransactionId}", request.TransactionId);
                return PollingResult<PaymentPollingResponse>.Failure(ex.Message, shouldContinue: true);
            }
        }

        private double GetStatusValue(string status) => status switch
        {
            "PROCESSING" => 1,
            "COMPLETED" => 2,
            "FAILED" => 3,
            _ => 0
        };
    }
}
