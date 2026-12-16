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
/// when a table with one of those names exists without it, so a reused emulator's own data is never deleted. Run one
/// target framework at a time: they share these tables.
/// </summary>
public sealed class EmulatorFixture : IDisposable
{
    public const string UrlVariable = "KUSTO_EMULATOR_URL";
    public const string Database = "NetDefaultDB";
    public const string TableMarker = "efcore-kusto-conformance-fixture";

    public string? Url { get; } = Environment.GetEnvironmentVariable(UrlVariable);
    public string? SkipReason { get; }

    public EmulatorFixture()
    {
        if (string.IsNullOrWhiteSpace(Url))
        {
            SkipReason = $"{UrlVariable} is not set; start the Kusto emulator to run these tests.";
            return;
        }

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

    public ShopContext CreateContext() => ShopContext.Create(Url!, Database, kusto => kusto.UseNoAuthentication());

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

    public void Dispose() { }
}
