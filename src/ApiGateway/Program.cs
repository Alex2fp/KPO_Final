var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var ordersBase = builder.Configuration.GetValue<string>("ORDERS_BASE_URL") ?? "http://orders-service:8080";
var paymentsBase = builder.Configuration.GetValue<string>("PAYMENTS_BASE_URL") ?? "http://payments-service:8080";

builder.Services
    .AddReverseProxy()
    .LoadFromMemory(
        routes: new[]
        {
            new Yarp.ReverseProxy.Configuration.RouteConfig
            {
                RouteId = "payments",
                ClusterId = "paymentsCluster",
                Match = new Yarp.ReverseProxy.Configuration.RouteMatch
                {
                    Path = "/payments/{**catch-all}"
                },
                Transforms = new[]
                {
                    new Dictionary<string, string> { ["PathRemovePrefix"] = "/payments" }
                }
            },
            new Yarp.ReverseProxy.Configuration.RouteConfig
            {
                RouteId = "orders",
                ClusterId = "ordersCluster",
                Match = new Yarp.ReverseProxy.Configuration.RouteMatch
                {
                    Path = "/orders/{**catch-all}"
                },
                Transforms = new[]
                {
                    new Dictionary<string, string> { ["PathRemovePrefix"] = "/orders" }
                }
            }
        },
        clusters: new[]
        {
            new Yarp.ReverseProxy.Configuration.ClusterConfig
            {
                ClusterId = "paymentsCluster",
                Destinations = new Dictionary<string, Yarp.ReverseProxy.Configuration.DestinationConfig>
                {
                    ["d1"] = new() { Address = paymentsBase.EndsWith("/") ? paymentsBase : paymentsBase + "/" }
                }
            },
            new Yarp.ReverseProxy.Configuration.ClusterConfig
            {
                ClusterId = "ordersCluster",
                Destinations = new Dictionary<string, Yarp.ReverseProxy.Configuration.DestinationConfig>
                {
                    ["d1"] = new() { Address = ordersBase.EndsWith("/") ? ordersBase : ordersBase + "/" }
                }
            }
        });

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/health", () => Results.Ok(new { status = "ok" }));

app.MapReverseProxy();

app.Run();
