using Microsoft.Extensions.DependencyInjection;
using Poller.Services;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Poller.Extensions
{
    public static class Extensions
    {
        // Program.cs or Startup.cs
        public static IServiceCollection ConfigureServices(this IServiceCollection services)
        {
            // Metrics
            services.AddSingleton<IPollingMetricsTracker, AppInsightsMetricsTracker>();
            // services.AddSingleton<IPollingMetricsTracker, NoOpMetricsTracker>(); // for testing

            // Repository
            services.AddSingleton(typeof(IPollingRepository<,>), typeof(ConcurrentPollingRepository<,>));

            // Polling Service
            services.AddSingleton<PollingService<PaymentPollingRequest, PaymentPollingResponse>>();

            // Domain-specific implementations
            services.AddScoped<IPollingStrategy<PaymentPollingRequest, PaymentPollingResponse>, PaymentPollingStrategy>();
            services.AddScoped<IPollingCondition<PaymentPollingResponse>, PaymentPollingCondition>();

            // HTTP Client
            services.AddHttpClient<PaymentPollingStrategy>();

            // Hosted Service
            services.AddHostedService(sp => sp.GetRequiredService<PollingService<PaymentPollingRequest, PaymentPollingResponse>>());

            return services;
        }
    }
}
