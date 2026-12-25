using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using EFCore.Kusto.Extensions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Xunit;

namespace EFCore.Kusto.Tests;

/// <summary>
/// Covers how updates are batched: each batch is one <c>.update</c> command, and a row that would take
/// the command past the configured maximum length starts the next batch. SaveChanges runs without a
/// cluster: each command is captured and its execution suppressed.
/// </summary>
public class KustoUpdateBatchTests
{
    private const string Cluster = "https://example.westus.kusto.windows.net";
    private const string Database = "SampleDb";

    [Fact]
    public void Updates_that_fit_are_sent_as_one_update_command()
    {
        var command = Assert.Single(SaveUpdates(rows: 3, maxUpdateCommandLength: null));

        Assert.StartsWith(".update table Items delete D append A <|", command);
        Assert.Equal(3, RowsIn(command));
        Assert.DoesNotContain('\r', command);
    }

    [Fact]
    public void A_command_stops_at_the_last_row_that_fits()
    {
        var fiveRows = Assert.Single(SaveUpdates(rows: 5, maxUpdateCommandLength: null));

        var commands = SaveUpdates(rows: 12, maxUpdateCommandLength: fiveRows.Length);

        Assert.Equal([5, 5, 2], commands.Select(RowsIn));
    }

    [Fact]
    public void Commands_stay_within_the_limit_and_send_every_row_once_when_rows_change_different_columns()
    {
        for (var limit = 250; limit < 1_500; limit += 7)
        {
            var commands = SaveUpdates(rows: 30, maxUpdateCommandLength: limit, ChangeOneColumn);

            Assert.All(commands, c => Assert.True(c.Length <= limit || RowsIn(c) == 1, $"limit {limit}: command of {c.Length}"));
            Assert.Equal(Enumerable.Range(0, 30).Select(Key), commands.SelectMany(KeysIn));
        }
    }

    [Fact]
    public void A_row_past_the_maximum_batch_size_starts_a_new_command_and_is_sent_once()
    {
        var commands = SaveUpdates(rows: 1_001, maxUpdateCommandLength: null);

        Assert.Equal([1_000, 1], commands.Select(RowsIn));
        Assert.Equal(Enumerable.Range(0, 1_001).Select(Key), commands.SelectMany(KeysIn));
    }

    [Fact]
    public void A_row_longer_than_the_limit_is_still_sent_on_its_own()
    {
        var commands = SaveUpdates(rows: 2, maxUpdateCommandLength: 10);

        Assert.Equal([1, 1], commands.Select(RowsIn));
    }

    [Fact]
    public void Changed_values_are_sent_as_typed_literals()
    {
        var capture = new CaptureAndSuppress();
        using var context = new TestContext(capture, null);
        var listing = new Listing { Id = "K0001", OnMarketDate = new DateOnly(2022, 12, 11), OffMarketDate = new DateOnly(2023, 1, 1), Price = 1m };
        context.Attach(listing);
        listing.OnMarketDate = new DateOnly(2022, 12, 12);
        listing.OffMarketDate = null;
        listing.Price = 2.5m;
        listing.Rooms = 3;

        context.SaveChanges();

        var command = Assert.Single(capture.Commands);
        Assert.Contains("\"OnMarketDate\": datetime(2022-12-12)", command);
        Assert.Contains("\"Price\": 2.5", command);
        Assert.Contains("\"Rooms\": 3", command);
        Assert.Contains("\"OffMarketDate\": null", command);
    }

    [Theory]
    [InlineData("6496285D-C352-474A-92CD-F6A1EDC062FC")]
    [InlineData("2026-12-22")]
    public void Changed_text_is_marked_so_kusto_keeps_guid_and_date_lookalikes_as_written(string text)
    {
        var capture = new CaptureAndSuppress();
        using var context = new TestContext(capture, null);
        var item = new Item { Id = "K0001", Name = "Original", Note = "Original" };
        context.Attach(item);
        item.Name = text;
        item.Note = null;
        item.Quantity = 2;

        context.SaveChanges();

        var command = Assert.Single(capture.Commands);
        Assert.Contains($"\"Name\": \"'{text}\"", command);
        Assert.Contains("\"Note\": \"'\"", command);
        Assert.Contains("\"Quantity\": 2", command);
        Assert.Contains("Name = iff(bag_has_key(changes, 'Name'), substring(tostring(changes['Name']), 1), Name)", command);
        Assert.Contains("Quantity = iff(bag_has_key(changes, 'Quantity'), changes['Quantity'], Quantity)", command);
    }

    [Fact]
    public void Changed_values_stored_as_text_are_sent_as_their_converted_text()
    {
        var capture = new CaptureAndSuppress();
        using var context = new TestContext(capture, null);
        var reference = new ExternalReference { Id = "K0001", ExternalId = Guid.Empty, State = ReferenceState.Active };
        context.Attach(reference);
        reference.ExternalId = Guid.Parse("6496285d-c352-474a-92cd-f6a1edc062fc");
        reference.State = ReferenceState.Closed;
        reference.Payload = [1, 2, 3];

        context.SaveChanges();

        var command = Assert.Single(capture.Commands);
        Assert.Contains("\"ExternalId\": \"'6496285d-c352-474a-92cd-f6a1edc062fc\"", command);
        Assert.Contains("\"State\": \"'Closed\"", command);
        Assert.Contains("\"Payload\": \"'AQID\"", command);
    }

    [Fact]
    public void Changed_text_preserves_null_returned_by_value_converter()
    {
        var capture = new CaptureAndSuppress();
        using var context = new TestContext(capture, null);
        var item = new Item { Id = "K0001", Note = "Original" };
        context.Attach(item);
        item.Note = "CLEAR";

        context.SaveChanges();

        var command = Assert.Single(capture.Commands);
        Assert.Contains("\"Note\": \"'\"", command);
    }

    [Fact]
    public void Inserted_dates_are_sent_as_plain_date_strings()
    {
        var capture = new CaptureAndSuppress();
        using var context = new TestContext(capture, null);
        context.Add(new Listing { Id = "K0001", OnMarketDate = new DateOnly(2026, 1, 1), Price = 1m });

        context.SaveChanges();

        var command = Assert.Single(capture.Commands);
        Assert.Contains("\"OnMarketDate\":\"2026-01-01\"", command);
    }

    [Fact]
    public void Changed_dates_ignore_the_current_culture()
    {
        var culture = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo("th-TH");
        try
        {
            var capture = new CaptureAndSuppress();
            using var context = new TestContext(capture, null);
            var listing = new Listing { Id = "K0001", OnMarketDate = new DateOnly(2022, 12, 11), Price = 1m };
            context.Attach(listing);
            listing.OnMarketDate = new DateOnly(2022, 12, 12);

            context.SaveChanges();

            Assert.Contains("\"OnMarketDate\": datetime(2022-12-12)", Assert.Single(capture.Commands));
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    private static List<string> SaveUpdates(int rows, int? maxUpdateCommandLength, Action<Item, int>? change = null)
    {
        var capture = new CaptureAndSuppress();
        using var context = new TestContext(capture, maxUpdateCommandLength);

        for (var i = 0; i < rows; i++)
        {
            var item = new Item { Id = Key(i), Name = "Original", Quantity = 1 };
            context.Attach(item);
            (change ?? ChangeNameAndQuantity)(item, i);
        }

        context.SaveChanges();

        return capture.Commands;
    }

    private static void ChangeNameAndQuantity(Item item, int i)
    {
        item.Name = "Changed";
        item.Quantity = 10 + i % 10;
    }

    private static void ChangeOneColumn(Item item, int i)
    {
        switch (i % 3)
        {
            case 0: item.Name = "Changed"; break;
            case 1: item.Quantity = 10 + i % 10; break;
            default: item.Note = "Changed"; break;
        }
    }

    private static IEnumerable<string> KeysIn(string command)
        => Regex.Matches(command, "^\"(K\\d+)\", dynamic", RegexOptions.Multiline).Select(m => m.Groups[1].Value);

    private static int RowsIn(string command) => KeysIn(command).Count();

    private static string Key(int i) => $"K{i:D4}";

    private sealed class CaptureAndSuppress : DbCommandInterceptor
    {
        public List<string> Commands { get; } = [];

        public override InterceptionResult<DbDataReader> ReaderExecuting(
            DbCommand command, CommandEventData eventData, InterceptionResult<DbDataReader> result)
        {
            Commands.Add(command.CommandText);
            return InterceptionResult<DbDataReader>.SuppressWithResult(new DataTable().CreateDataReader());
        }
    }

    private sealed class Item
    {
        public string Id { get; set; } = "";
        public string? Name { get; set; }
        public int? Quantity { get; set; }
        public string? Note { get; set; }
    }

    private sealed class Listing
    {
        public string Id { get; set; } = "";
        public DateOnly OnMarketDate { get; set; }
        public DateOnly? OffMarketDate { get; set; }
        public decimal Price { get; set; }
        public int Rooms { get; set; }
    }

    private enum ReferenceState { Active, Closed }

    private sealed class ExternalReference
    {
        public string Id { get; set; } = "";
        public Guid ExternalId { get; set; }
        public ReferenceState State { get; set; }
        public byte[]? Payload { get; set; }
    }

    private sealed class TestContext(DbCommandInterceptor interceptor, int? maxUpdateCommandLength) : DbContext
    {
        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
            => optionsBuilder
                .UseKusto(Cluster, KustoUpdateBatchTests.Database, kusto =>
                {
                    if (maxUpdateCommandLength is { } length)
                        kusto.UseMaxUpdateCommandLength(length);
                })
                .AddInterceptors(interceptor);

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Item>(e =>
            {
                e.ToTable("Items").HasKey(x => x.Id);
                e.Property(x => x.Note).HasConversion<string?>(v => v == "CLEAR" ? null : v, v => v);
            });
            modelBuilder.Entity<Listing>(e => e.ToTable("Listings").HasKey(x => x.Id));
            modelBuilder.Entity<ExternalReference>(e =>
            {
                e.ToTable("ExternalReferences").HasKey(x => x.Id);
                e.Property(x => x.ExternalId).HasConversion<string>();
                e.Property(x => x.State).HasConversion<string>();
            });
        }
    }
}
