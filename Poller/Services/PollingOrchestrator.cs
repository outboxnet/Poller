using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace Poller.Services
{
    public class PollingOrchestrator : IPollingOrchestrator
    {
        private readonly IServiceProvider _serviceProvider;
        private readonly IPollingMetricsTracker _metricsTracker;
        private readonly ILogger<PollingOrchestrator> _logger;
        private readonly ConcurrentDictionary<Guid, List<Func<PollingUpdateEvent, Task>>> _subscribers;
        private readonly ConcurrentDictionary<Guid, DateTime> _lastUpdateTime;

        public PollingOrchestrator(
            IServiceProvider serviceProvider,
            IPollingMetricsTracker metricsTracker,
            ILogger<PollingOrchestrator> logger)
        {
            _serviceProvider = serviceProvider;
            _metricsTracker = metricsTracker;
            _logger = logger;
            _subscribers = new ConcurrentDictionary<Guid, List<Func<PollingUpdateEvent, Task>>>();
            _lastUpdateTime = new ConcurrentDictionary<Guid, DateTime>();
        }

        public async Task<PollingResponse> StartPollingAsync<TRequest, TResponse>(
            string pollingType,
            TRequest request,
            PollingOptions options = null,
            CancellationToken cancellationToken = default)
        {
            // Get or create the polling service for this type
            var pollingService = GetPollingService<TRequest, TResponse>();

            // Create configuration
            var config = new PollingConfiguration
            {
                MaxAttempts = options?.MaxAttempts ?? 30,
                InitialDelay = options?.InitialDelay ?? TimeSpan.FromSeconds(1),
                MaxDelay = options?.MaxDelay ?? TimeSpan.FromSeconds(30),
                Timeout = options?.Timeout ?? TimeSpan.FromMinutes(5),
                BackoffMultiplier = options?.BackoffMultiplier ?? 2.0
            };

            // Enqueue the polling request
            var pollingId = await pollingService.EnqueuePollingAsync(request, config, cancellationToken);

            // Track metadata if provided
            if (options?.Metadata != null && options.Metadata.Any())
            {
                _metricsTracker.RecordDomainMetric(pollingType, "PollingMetadata",
                    options.Metadata.ToDictionary(kvp => kvp.Key, kvp => 1.0));
            }

            _metricsTracker.RecordPollingStarted(pollingType);

            // Start background monitoring if notifications requested
            if (options?.NotifyOnEachAttempt == true)
            {
                _ = MonitorPollingProgressAsync(pollingId, pollingType, cancellationToken);
            }

            return new PollingResponse
            {
                PollingId = pollingId,
                PollingType = pollingType,
                Status = PollingStatus.Pending,
                StartedAt = DateTime.UtcNow,
                StatusUrl = $"/api/polling/{pollingId}"
            };
        }

        public async Task<PollingStatusResponse> GetStatusAsync(Guid pollingId, CancellationToken cancellationToken = default)
        {
            // Need to determine the type - in production, store type mapping
            var pollingData = await GetPollingDataAsync(pollingId);
            if (pollingData == null)
                return null;

            var duration = pollingData.CompletedAt.HasValue
                ? pollingData.CompletedAt.Value - pollingData.CreatedAt
                : (TimeSpan?)null;

            return new PollingStatusResponse
            {
                PollingId = pollingId,
                Status = pollingData.Status,
                Attempts = pollingData.Attempts?.Count ?? 0,
                CompletedAt = pollingData.Status == PollingStatus.Completed ? DateTime.UtcNow : (DateTime?)null,
                Result = pollingData.Result,
                FailureReason = pollingData.FailureReason,
                Duration = duration,
                RecentAttempts = pollingData.Attempts?
                    .OrderByDescending(a => a.AttemptNumber)
                    .Take(5)
                    .Select(a => new PollingAttemptSummary
                    {
                        AttemptNumber = a.AttemptNumber,
                        Timestamp = a.EndTime,
                        Success = a.IsSuccess,
                        Duration = a.Duration,
                        Error = a.ErrorMessage
                    }).ToList()
            };
        }

        public async Task<bool> CancelPollingAsync(Guid pollingId, CancellationToken cancellationToken = default)
        {
            var cancelled = false;

            // Try to cancel in all known polling services
            foreach (var serviceType in GetRegisteredPollingServices())
            {
                var method = serviceType.GetMethod("CancelPollingAsync");
                if (method != null)
                {
                    var service = _serviceProvider.GetRequiredService(serviceType);
                    var result = await (Task<bool>)method.Invoke(service, new object[] { pollingId, cancellationToken });
                    if (result)
                    {
                        cancelled = true;
                        break;
                    }
                }
            }

            if (cancelled)
            {
                await NotifySubscribersAsync(pollingId, new PollingUpdateEvent
                {
                    PollingId = pollingId,
                    Status = PollingStatus.Cancelled,
                    Timestamp = DateTime.UtcNow,
                    Message = "Polling cancelled by user"
                });
            }

            return cancelled;
        }

        public async IAsyncEnumerable<PollingUpdateEvent> SubscribeToUpdatesAsync(
            Guid pollingId,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            var queue = Channel.CreateUnbounded<PollingUpdateEvent>();

            var handler = new Func<PollingUpdateEvent, Task>(async update =>
            {
                await queue.Writer.WriteAsync(update, cancellationToken);
            });

            // Subscribe
            _subscribers.AddOrUpdate(pollingId,
                new List<Func<PollingUpdateEvent, Task>> { handler },
                (_, list) => { list.Add(handler); return list; });

            try
            {
                // Send initial status
                var status = await GetStatusAsync(pollingId, cancellationToken);
                if (status != null)
                {
                    yield return new PollingUpdateEvent
                    {
                        PollingId = pollingId,
                        Status = status.Status,
                        Timestamp = DateTime.UtcNow,
                        Message = $"Current status: {status.Status}"
                    };
                }

                // Stream updates
                await foreach (var update in queue.Reader.ReadAllAsync(cancellationToken))
                {
                    yield return update;
                }
            }
            finally
            {
                // Unsubscribe
                if (_subscribers.TryGetValue(pollingId, out var handlers))
                {
                    handlers.Remove(handler);
                    if (!handlers.Any())
                        _subscribers.TryRemove(pollingId, out _);
                }
            }
        }

        private async Task MonitorPollingProgressAsync(Guid pollingId, string pollingType, CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(1000, cancellationToken);

                var status = await GetStatusAsync(pollingId, cancellationToken);
                if (status == null) break;

                var lastUpdate = _lastUpdateTime.GetOrAdd(pollingId, DateTime.MinValue);
                if (status.Attempts > 0 && status.RecentAttempts.Any() &&
                    status.RecentAttempts.First().Timestamp > lastUpdate)
                {
                    var latestAttempt = status.RecentAttempts.First();
                    await NotifySubscribersAsync(pollingId, new PollingUpdateEvent
                    {
                        PollingId = pollingId,
                        Status = status.Status,
                        AttemptNumber = latestAttempt.AttemptNumber,
                        Timestamp = latestAttempt.Timestamp,
                        Message = latestAttempt.Success ? "Attempt succeeded" : $"Attempt failed: {latestAttempt.Error}",
                        PartialResult = status.Result
                    });

                    _lastUpdateTime[pollingId] = latestAttempt.Timestamp;
                }

                if (status.Status == PollingStatus.Completed ||
                    status.Status == PollingStatus.Failed ||
                    status.Status == PollingStatus.TimedOut ||
                    status.Status == PollingStatus.Cancelled)
                {
                    break;
                }
            }
        }

        private async Task NotifySubscribersAsync(Guid pollingId, PollingUpdateEvent updateEvent)
        {
            if (_subscribers.TryGetValue(pollingId, out var handlers))
            {
                var tasks = handlers.Select(h => h(updateEvent));
                await Task.WhenAll(tasks);
            }
        }

        private PollingService<TRequest, TResponse> GetPollingService<TRequest, TResponse>()
        {
            return _serviceProvider.GetRequiredService<PollingService<TRequest, TResponse>>();
        }

        private async Task<dynamic> GetPollingDataAsync(Guid pollingId)
        {
            // Try to find the polling data from any repository
            foreach (var repoType in GetRegisteredRepositories())
            {
                var repo = _serviceProvider.GetRequiredService(repoType);
                var method = repoType.GetMethod("GetAsync");
                if (method != null)
                {
                    var result = await (Task<dynamic>)method.Invoke(repo, new object[] { pollingId });
                    if (result != null)
                        return result;
                }
            }
            return null;
        }

        private IEnumerable<Type> GetRegisteredPollingServices()
        {
            // In production, maintain a registry
            return new[] { typeof(PollingService<,>) };
        }

        private IEnumerable<Type> GetRegisteredRepositories()
        {
            return new[] { typeof(IPollingRepository<,>) };
        }
    }
}
