using System.Linq;
using EFCore.Kusto.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EFCore.Kusto.Tests;

/// <summary>
/// <c>Any()</c> must always return exactly one bool row. EF's shaper calls <c>Single()</c> on the result, so a
/// query that returns no rows when nothing matches throws "Sequence contains no elements".
/// </summary>
public class KustoAnyTests
{
    [Fact]
    public void Any_always_returns_a_row_so_no_match_yields_false()
    {
        var options = new DbContextOptionsBuilder<AnyTestContext>()
            .UseKusto("https://example.westus.kusto.windows.net", "SampleDb")
            .Options;
        using var ctx = new AnyTestContext(options);

        var query = ctx.Item.Select(i => ctx.Item.Where(x => x.Id == 1).Take(1).Any());

        var kql = query.ToQueryString();

        Assert.Contains("| count | project Exists = Count > 0", kql);
        Assert.DoesNotContain("where Count", kql);
    }

    private sealed class AnyTestContext(DbContextOptions<AnyTestContext> options) : DbContext(options)
    {
        public DbSet<Item> Item => Set<Item>();

        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<Item>(b =>
            {
                b.ToTable("Item");
                b.HasKey(i => i.Id);
            });
    }

    private sealed class Item
    {
        public long Id { get; set; }
    }
}
