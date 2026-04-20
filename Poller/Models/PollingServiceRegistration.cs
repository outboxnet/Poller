using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Poller.Services;

namespace Poller.Models
{
    // Thread-safe service registration
    public static class PollingServiceRegistration
    {
        public static IServiceCollection AddThreadSafePollingService<TRequest, TResponse>(
            this IServiceCollection services,
            Action<PollingServiceConfiguration> configure = null)
        {
            var config = new PollingServiceConfiguration();
            configure?.Invoke(config);

            services.AddSingleton(Options.Create(config));
            services.AddSingleton<IPollingMetricsTracker, AppInsightsMetricsTracker>();
            services.AddSingleton(typeof(IPollingRepository<TRequest, TResponse>),
                typeof(ConcurrentPollingRepository<TRequest, TResponse>));
            services.AddSingleton<PollingService<TRequest, TResponse>>();
            services.AddHostedService(sp => sp.GetRequiredService<PollingService<TRequest, TResponse>>());

            return services;
        }
    }
}
