using EFCore.Kusto.ConformanceTests.Model;
using EFCore.Kusto.Extensions;
using EFCore.Kusto.Storage;
using Kusto.Data;
using Kusto.Data.Common;
using Kusto.Data.Net.Client;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;

namespace EFCore.Kusto.ConformanceTests.Infrastructure;

/// <summary>
/// Loads <see cref="SeedData"/> into a local Kusto emulator (the <c>kustainer-linux</c> container). Set
/// <c>KUSTO_EMULATOR_URL</c> (e.g. <c>http://localhost:8080</c>) to enable; without it the emulator tests skip.
/// Setup drops and recreates the Customers, Orders, OrderLines and Products tables in <see cref="Database"/>. It only
/// ever drops tables it created itself (they carry <see cref="TableMarker"/> as their docstring) and refuses to run
/// when a table with one of those names exists without it, so a reused emulator's own data is never deleted. Test
/// hosts running at the same time (one per target framework) share these tables, so each fixture holds a
/// machine-wide lock for its lifetime and they take turns.
/// </summary>
public sealed class EmulatorFixture : IDisposable
{
    public const string UrlVariable = "KUSTO_EMULATOR_URL";
    public const string Database = "NetDefaultDB";
    public const string TableMarker = "efcore-kusto-conformance-fixture";

    public string? Url { get; } = Environment.GetEnvironmentVariable(UrlVariable);
    public string? SkipReason { get; }

    private static string LockPath => Path.Combine(Path.GetTempPath(), "efcore-kusto-emulator.lock");

    private readonly FileStream? _emulatorLock;

    public EmulatorFixture()
    {
        if (string.IsNullOrWhiteSpace(Url))
        {
            SkipReason = $"{UrlVariable} is not set; start the Kusto emulator to run these tests.";
            return;
        }

        _emulatorLock = LockAndRun(LockPath, LoadSeedData);
    }

    /// <summary>
    /// Takes the lock, runs <paramref name="setup"/>, and returns the lock still held. If setup throws, the lock is
    /// released first: xUnit doesn't dispose a fixture whose constructor threw, so nothing else would release it and
    /// other test hosts would stay blocked.
    /// </summary>
    internal static FileStream LockAndRun(string lockPath, Action setup)
    {
        var emulatorLock = AcquireEmulatorLock(lockPath);
        try
        {
            setup();
        }
        catch
        {
            emulatorLock.Dispose();
            throw;
        }

        return emulatorLock;
    }

    private void LoadSeedData()
    {
        using var context = CreateContext();
        using var admin = KustoClientFactory.CreateCslAdminProvider(new KustoConnectionStringBuilder(Url) { InitialCatalog = Database });
        RefuseToReplaceForeignTables(admin, context.Model.GetEntityTypes().Select(e => e.GetTableName()!).ToHashSet());
        foreach (var entity in context.Model.GetEntityTypes())
        {
            var table = entity.GetTableName()!;
            var columns = Columns(entity);
            var schema = string.Join(", ", columns.Select(c => $"['{c.Name}']:{c.Type}"));
            var rows = Rows(entity.ClrType).Select(row => string.Join(", ",
                columns.Select(c => KustoLiteral.Format(c.Property.PropertyInfo!.GetValue(row), c.Type))));

            admin.ExecuteControlCommand($".drop table ['{table}'] ifexists");
            admin.ExecuteControlCommand($".create table ['{table}'] ({schema}) with (docstring='{TableMarker}')");
            admin.ExecuteControlCommand(
                $".set-or-append ['{table}'] <| datatable({schema}) [\n{string.Join(",\n", rows)}\n]");
        }
    }

    /// <summary>
    /// Every test host (one per target framework, possibly running at the same time) recreates the same tables, so only
    /// one may own the emulator at a time. The lock is held until <see cref="Dispose"/>, when the test class is done,
    /// and the operating system releases it if the host crashes.
    /// </summary>
    internal static FileStream AcquireEmulatorLock(string path)
    {
        var giveUp = DateTime.UtcNow + TimeSpan.FromMinutes(15);
        while (true)
        {
            try
            {
                return new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException) when (DateTime.UtcNow < giveUp)
            {
                Thread.Sleep(250);
            }
        }
    }

    private static void RefuseToReplaceForeignTables(ICslAdminProvider admin, ISet<string> tables)
    {
        var foreign = new List<string>();
        using (var reader = admin.ExecuteControlCommand(".show tables"))
        {
            var name = reader.GetOrdinal("TableName");
            var docstring = reader.GetOrdinal("DocString");
            while (reader.Read())
            {
                // A table created without a docstring reads back as null.
                var doc = reader.IsDBNull(docstring) ? "" : reader.GetString(docstring);
                if (tables.Contains(reader.GetString(name)) && doc != TableMarker)
                    foreign.Add(reader.GetString(name));
            }
        }

        if (foreign.Count > 0)
            throw new InvalidOperationException(
                $"Refusing to drop {string.Join(", ", foreign)} in {Database}: not created by this fixture (docstring '{TableMarker}'). " +
                "Use a fresh emulator, or drop them yourself first, e.g. .drop tables (" + string.Join(", ", foreign) + ") ifexists.");
    }

    // UseIsEmptyForStringIsNull: Kusto strings are never null, so `x.Field == null` only finds missing values as isempty().
    public ShopContext CreateContext() =>
        ShopContext.Create(Url!, Database, kusto => kusto.UseNoAuthentication().UseIsEmptyForStringIsNull());

    private static List<(string Name, string Type, IProperty Property)> Columns(IEntityType entity)
    {
        var table = StoreObjectIdentifier.Table(entity.GetTableName()!, entity.GetSchema());
        return entity.GetProperties()
            .Select(p => (p.GetColumnName(table)!, p.GetRelationalTypeMapping().StoreType, p))
            .ToList();
    }

    private static IEnumerable<object> Rows(Type clrType) =>
        clrType == typeof(Customer) ? SeedData.Instance.CustomerList
        : clrType == typeof(Order) ? SeedData.Instance.OrderList
        : clrType == typeof(OrderLine) ? SeedData.Instance.OrderLineList
        : clrType == typeof(Product) ? SeedData.Instance.ProductList
        : throw new InvalidOperationException($"No seed data for {clrType.Name}");

    public void Dispose() => _emulatorLock?.Dispose();
}
