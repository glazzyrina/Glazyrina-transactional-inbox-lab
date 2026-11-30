using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton(new DbConnectionFactory(
    builder.Configuration.GetConnectionString("Postgres")!));

builder.Services.AddSingleton<RabbitConsumer>();
builder.Services.AddSingleton<InboxProcessor>();

builder.Services.AddHostedService<DbInitializer>();
builder.Services.AddHostedService<InboxConsumerService>();
builder.Services.AddHostedService<InboxCleanupService>();

await builder.Build().RunAsync();
