using System;
using System.Linq;
using Azure.Identity;
using EFCore.Kusto.Extensions;
using EFCore.Kusto.Infrastructure.Internal;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EFCore.Kusto.Tests;

public class KustoOptionsExtensionTests
{
    private const string Cluster = "https://example.westus.kusto.windows.net";
    private const string Database = "SampleDb";

    [Fact]
    public void UseKusto_sets_cluster_and_database()
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        builder.UseKusto(Cluster, Database);

        var extension = builder.Options.FindExtension<KustoOptionsExtension>();

        Assert.NotNull(extension);
        Assert.Equal(Cluster, extension!.ClusterUrl);
        Assert.Equal(Database, extension.Database);
        Assert.Equal(KustoAuthenticationStrategy.DefaultAzureCredential, extension.AuthenticationStrategy);
    }

    [Theory]
    [InlineData(null, Database, "clusterUrl")]
    [InlineData(" ", Database, "clusterUrl")]
    [InlineData(Cluster, null, "database")]
    [InlineData(Cluster, " ", "database")]
    public void UseKusto_validates_required_arguments(string? cluster, string? database, string expectedParam)
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        var ex = Assert.Throws<ArgumentException>(() => builder.UseKusto(cluster!, database!));

        Assert.Equal(expectedParam, ex.ParamName);
    }

    [Fact]
    public void UseKusto_configures_managed_identity()
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        builder.UseKusto(Cluster, Database, kusto => kusto.UseManagedIdentity("client-id"));

        var extension = builder.Options.FindExtension<KustoOptionsExtension>();

        Assert.NotNull(extension);
        Assert.Equal(KustoAuthenticationStrategy.ManagedIdentity, extension!.AuthenticationStrategy);
        Assert.Equal("client-id", extension.ManagedIdentityClientId);
        Assert.Null(extension.ApplicationClientId);
    }

    [Fact]
    public void UseKusto_configures_application_registration()
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        builder.UseKusto(Cluster, Database, kusto =>
            kusto.UseApplicationAuthentication("tenant-id", "client-id", "secret"));

        var extension = builder.Options.FindExtension<KustoOptionsExtension>();

        Assert.NotNull(extension);
        Assert.Equal(KustoAuthenticationStrategy.Application, extension!.AuthenticationStrategy);
        Assert.Equal("tenant-id", extension.ApplicationTenantId);
        Assert.Equal("client-id", extension.ApplicationClientId);
        Assert.Equal("secret", extension.ApplicationClientSecret);
    }

    [Fact]
    public void UseKusto_configures_no_authentication_and_clears_earlier_credentials()
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        builder.UseKusto(Cluster, Database, kusto =>
            kusto.UseApplicationAuthentication("tenant-id", "client-id", "secret").UseNoAuthentication());

        var extension = builder.Options.FindExtension<KustoOptionsExtension>();

        Assert.NotNull(extension);
        Assert.Equal(KustoAuthenticationStrategy.None, extension!.AuthenticationStrategy);
        Assert.Null(extension.ApplicationClientSecret);
        Assert.Null(extension.Credential);
    }

    [Fact]
    public void AddEntityFrameworkKusto_registers_provider_services()
    {
        var services = new ServiceCollection();

        services.AddEntityFrameworkKusto();

        using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetService<IDatabaseProvider>());
    }

    [Fact]
    public void Service_registration_adds_credentials()
    {
        var services = new ServiceCollection();

        services.AddKustoManagedIdentityCredential("client-id");
        services.AddKustoApplicationRegistration("tenant", "client", "secret");

        using var provider = services.BuildServiceProvider();

        var credential = provider.GetRequiredService<Azure.Core.TokenCredential>();

        Assert.IsType<ClientSecretCredential>(credential);
    }

    [Fact]
    public void UseMaxUpdateCommandLength_sets_the_length_and_survives_later_options()
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        builder.UseKusto(Cluster, Database, kusto => kusto.UseMaxUpdateCommandLength(1_500_000).UseManagedIdentity());

        var extension = builder.Options.FindExtension<KustoOptionsExtension>();

        Assert.Equal(1_500_000, extension!.MaxUpdateCommandLength);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void UseMaxUpdateCommandLength_rejects_non_positive_lengths(int length)
    {
        var builder = new DbContextOptionsBuilder<TestContext>();

        Assert.Throws<ArgumentOutOfRangeException>(
            () => builder.UseKusto(Cluster, Database, kusto => kusto.UseMaxUpdateCommandLength(length)));
    }

    [Fact]
    public void Contexts_for_different_databases_share_one_internal_service_provider_and_keep_their_own_database()
    {
        var databases = Enumerable.Range(1, 25).Select(feed => $"Feed{feed}").ToList();

        var providers = databases.Select(database =>
        {
            using var context = new TestContext(new DbContextOptionsBuilder<TestContext>().UseKusto(Cluster, database).Options);
            Assert.Equal(database, context.Database.GetDbConnection().Database);
            return context.GetService<IDatabaseProvider>();
        }).ToList();

        Assert.All(providers, provider => Assert.Same(providers[0], provider));
    }

    [Fact]
    public void Contexts_with_different_TreatNullAsEmpty_use_separate_internal_service_providers()
    {
        using var defaultContext = new TestContext(new DbContextOptionsBuilder<TestContext>()
            .UseKusto(Cluster, Database).Options);
        using var nullAsEmptyContext = new TestContext(new DbContextOptionsBuilder<TestContext>()
            .UseKusto(Cluster, Database, kusto => kusto.UseIsEmptyForStringIsNull()).Options);

        Assert.NotSame(defaultContext.GetService<IDatabaseProvider>(), nullAsEmptyContext.GetService<IDatabaseProvider>());
    }

    private sealed class TestContext : DbContext
    {
        public TestContext(DbContextOptions<TestContext> options)
            : base(options)
        {
        }
    }
}