using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using EFCore.Kusto.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EFCore.Kusto.Tests;

/// <summary>
/// Ground truth for scalar string-instance-method translation in
/// <see cref="EFCore.Kusto.Query.Internal.KustoSqlTranslatingExpressionVisitor"/>.
/// <c>Contains</c>/<c>StartsWith</c>/<c>EndsWith</c> (the single-<c>string</c>-argument
/// overloads) translate to Kusto's native <c>contains_cs</c>/<c>startswith_cs</c>/
/// <c>endswith_cs</c> operators via <see cref="EFCore.Kusto.Query.ExpressionTranslators.KustoStringMethodTranslator"/>
/// and <see cref="EFCore.Kusto.Query.Internal.KustoStringOperatorExpression"/> — this
/// is the fix for the OData <c>contains()</c> filter crash
/// (<c>NotSupportedException: Expression not translatable to Kusto: ...Contains(...)</c>).
/// The <c>_cs</c> ("case sensitive") variants are used deliberately: Kusto's
/// plain <c>contains</c>/<c>startswith</c>/<c>endswith</c> are case-INsensitive
/// by default, which would not match C#'s case-sensitive <c>Contains</c>/
/// <c>StartsWith</c>/<c>EndsWith</c> semantics or this provider's existing
/// case-sensitive <c>==</c>/<c>strcmp</c>-based comparisons.
/// <para>
/// <c>ToLower</c>/<c>ToUpper</c>/<c>Trim</c>/<c>Substring</c>/<c>IndexOf</c>/<c>Length</c> and string
/// concatenation are the other OData string functions (<c>tolower</c>, <c>toupper</c>, <c>trim</c>,
/// <c>substring</c>, <c>indexof</c>, <c>length</c>, <c>concat</c>). Their cases below compare the EXACT
/// whole query, so a passing test proves the wiring (function wrapped in an operator, nullable
/// columns wrapped in <c>coalesce</c>), not just that a fragment appears somewhere.
/// </para>
/// </summary>
public class KustoStringMethodTranslationTests
{
    private const string ClusterUrl = "https://example.westus.kusto.windows.net";
    private const string Database = "SampleDb";

    [Fact]
    public void Contains_on_scalar_string_property_translates_to_contains_cs()
    {
        using var context = CreateContext();
        var kql = context.Properties.Where(p => p.AssociationName.Contains("CAMS")).ToQueryString();

        Assert.Contains("(AssociationName contains_cs \"CAMS\")", kql);
    }

    [Fact]
    public void String_constant_escapes_quotes_backslashes_and_newlines()
    {
        using var context = CreateContext();
        var kql = context.Properties.Where(p => p.AssociationName == "a\"b\\c\nd").ToQueryString();

        Assert.Contains("\"a\\\"b\\\\c\\nd\"", kql);
    }

    [Fact]
    public void StartsWith_on_scalar_string_property_translates_to_startswith_cs()
    {
        using var context = CreateContext();
        var kql = context.Properties.Where(p => p.AssociationName.StartsWith("CAMS")).ToQueryString();

        Assert.Contains("(AssociationName startswith_cs \"CAMS\")", kql);
    }

    [Fact]
    public void EndsWith_on_scalar_string_property_translates_to_endswith_cs()
    {
        using var context = CreateContext();
        var kql = context.Properties.Where(p => p.AssociationName.EndsWith("CAMS")).ToQueryString();

        Assert.Contains("(AssociationName endswith_cs \"CAMS\")", kql);
    }

    [Fact]
    public void Negated_Contains_on_scalar_string_property_wraps_contains_cs_in_not()
    {
        using var context = CreateContext();
        var kql = context.Properties.Where(p => !p.AssociationName.Contains("CAMS")).ToQueryString();

        Assert.Contains("not (", kql);
        Assert.Contains("(AssociationName contains_cs \"CAMS\")", kql);
    }

    [Fact]
    public void Contains_char_overload_on_scalar_string_property_is_still_unhandled()
    {
        // Only the single-string-argument overloads are translated. The
        // char overload is a separate MethodInfo and isn't matched by
        // KustoStringMethodTranslator, so it's still expected to throw.
        using var context = CreateContext();
        Assert.Throws<NotSupportedException>(
            () => context.Properties.Where(p => p.AssociationName.Contains('C')).ToQueryString());
    }

    // ============================================================
    // ToLower / ToUpper / Trim / Substring / IndexOf / Length / concat
    // ============================================================

    private const string AllColumns =
        "| project ListingKey = ListingKey, AssociationName = AssociationName, Nickname = Nickname, Note = Note";

    private static string Where(string predicate) => $"Property\n| where {predicate}\n{AllColumns}";

    private static string OrderBy(string ordering) => $"Property\n| order by {ordering}\n{AllColumns}";

    private static readonly Dictionary<string, (Func<PropertyTestContext, IQueryable> Query, string Expected)> Cases = BuildCases();

    public static IEnumerable<object[]> CaseNames => BuildCases().Keys.Select(k => new object[] { k });

    private static Dictionary<string, (Func<PropertyTestContext, IQueryable> Query, string Expected)> BuildCases()
    {
        var term = "cams";
        var start = 3;

        return new Dictionary<string, (Func<PropertyTestContext, IQueryable> Query, string Expected)>
        {
            // ToLower / ToUpper. The OData shape contains(tolower(x), 'y') reaches EF as
            // ToLower().Contains(<parameter>): the function must carry a type mapping to sit
            // inside the contains_cs operator node.
            ["tolower_contains_constant"] = (
                c => c.Properties.Where(p => p.AssociationName.ToLower().Contains("cams")),
                Where("(tolower(AssociationName) contains_cs \"cams\")")),
            ["tolower_contains_variable"] = (
                c => c.Properties.Where(p => p.AssociationName.ToLower().Contains(term)),
                "-- term='cams'\n" + Where("(tolower(AssociationName) contains_cs term)")),
            ["tolower_startswith"] = (
                c => c.Properties.Where(p => p.AssociationName.ToLower().StartsWith("ca")),
                Where("(tolower(AssociationName) startswith_cs \"ca\")")),
            ["tolower_endswith"] = (
                c => c.Properties.Where(p => p.AssociationName.ToLower().EndsWith("ms")),
                Where("(tolower(AssociationName) endswith_cs \"ms\")")),
            ["not_tolower_contains"] = (
                c => c.Properties.Where(p => !p.AssociationName.ToLower().Contains("cams")),
                Where("not ((tolower(AssociationName) contains_cs \"cams\"))")),
            ["tolower_equals"] = (
                c => c.Properties.Where(p => p.AssociationName.ToLower() == "cams"),
                Where("tolower(AssociationName) == \"cams\"")),
            ["toupper_equals"] = (
                c => c.Properties.Where(p => p.AssociationName.ToUpper() == "CAMS"),
                Where("toupper(AssociationName) == \"CAMS\"")),
            ["tolower_on_nullable_column"] = (
                c => c.Properties.Where(p => p.Note!.ToLower() == "x"),
                Where("tolower(Note) == \"x\"")),
            ["tolower_both_sides"] = (
                c => c.Properties.Where(p => p.AssociationName.ToLower() == p.Nickname!.ToLower()),
                Where("tolower(AssociationName) == tolower(Nickname)")),
            ["orderby_tolower"] = (
                c => c.Properties.OrderBy(p => p.AssociationName.ToLower()),
                OrderBy("tolower(AssociationName) asc")),
            ["select_tolower"] = (
                c => c.Properties.Select(p => p.AssociationName.ToLower()),
                "Property\n| project tolower(AssociationName)"),

            // Trim: Kusto's trim(regex, text), with \s+ standing in for whitespace.
            ["trim_equals"] = (
                c => c.Properties.Where(p => p.AssociationName.Trim() == "CAMS"),
                Where("trim(\"\\\\s+\", AssociationName) == \"CAMS\"")),
            ["trim_then_tolower"] = (
                c => c.Properties.Where(p => p.AssociationName.Trim().ToLower() == "cams"),
                Where("tolower(trim(\"\\\\s+\", AssociationName)) == \"cams\"")),
            ["trim_contains"] = (
                c => c.Properties.Where(p => p.AssociationName.Trim().Contains("CA")),
                Where("(trim(\"\\\\s+\", AssociationName) contains_cs \"CA\")")),

            // Substring: 0-based in both C# and Kusto.
            ["substring_start"] = (
                c => c.Properties.Where(p => p.AssociationName.Substring(3) == "MS"),
                Where("substring(AssociationName, int(3)) == \"MS\"")),
            ["substring_start_length"] = (
                c => c.Properties.Where(p => p.AssociationName.Substring(0, 1) == "C"),
                Where("substring(AssociationName, int(0), int(1)) == \"C\"")),
            ["substring_variable_start"] = (
                c => c.Properties.Where(p => p.AssociationName.Substring(start) == "MS"),
                "-- start='3'\n" + Where("substring(AssociationName, start) == \"MS\"")),

            // IndexOf: 0-based, -1 when absent, in both.
            ["indexof_constant"] = (
                c => c.Properties.Where(p => p.AssociationName.IndexOf("@") > 0),
                Where("indexof(AssociationName, \"@\") > int(0)")),
            ["indexof_variable"] = (
                c => c.Properties.Where(p => p.AssociationName.IndexOf(term) >= 0),
                "-- term='cams'\n" + Where("indexof(AssociationName, term) >= int(0)")),

            // Length (a property, translated by KustoStringMemberTranslator).
            ["length_greater_than"] = (
                c => c.Properties.Where(p => p.AssociationName.Length > 10),
                Where("strlen(AssociationName) > int(10)")),
            ["length_equals_zero"] = (
                c => c.Properties.Where(p => p.AssociationName.Length == 0),
                Where("strlen(AssociationName) == int(0)")),
            ["length_of_nullable_column"] = (
                c => c.Properties.Where(p => p.Note!.Length > 3),
                Where("strlen(Note) > int(3)")),
            ["orderby_length_descending"] = (
                c => c.Properties.OrderByDescending(p => p.AssociationName.Length),
                OrderBy("strlen(AssociationName) desc")),
            ["select_length"] = (
                c => c.Properties.Select(p => new { p.ListingKey, p.AssociationName.Length }),
                "Property\n| project ListingKey = ListingKey, Length = strlen(AssociationName)"),

            // Concat: EF emits COALESCE(a, '') + COALESCE(b, '') for nullable operands. Kusto has no
            // uppercase COALESCE and + does not concatenate strings, so the generator emits
            // strcat(coalesce(a, ""), coalesce(b, "")).
            ["concat_nullable_columns"] = (
                c => c.Properties.Where(p => string.Concat(p.Note, p.Nickname) == "CAMS"),
                Where("(strcat(coalesce(Note, \"\"), coalesce(Nickname, \"\"))) == \"CAMS\"")),
            ["concat_three_parts"] = (
                c => c.Properties.Where(p => p.AssociationName + "-" + p.ListingKey == "x"),
                Where("(strcat(strcat(AssociationName, \"-\"), ListingKey)) == \"x\"")),
            ["select_concat"] = (
                c => c.Properties.Select(p => p.AssociationName + p.ListingKey),
                "Property\n| project strcat(AssociationName, ListingKey)"),

            // COALESCE on its own (C# ??).
            ["coalesce_select"] = (
                c => c.Properties.Select(p => p.Note ?? "none"),
                "Property\n| project coalesce(Note, \"none\")"),
            ["coalesce_where"] = (
                c => c.Properties.Where(p => (p.Note ?? "") == "x"),
                Where("coalesce(Note, \"\") == \"x\"")),
        };
    }

    [Theory]
    [MemberData(nameof(CaseNames))]
    public void Translates_to_exact_kql(string name)
    {
        using var context = CreateContext();
        var (query, expected) = Cases[name];

        Assert.Equal(expected, NormalizeParameterNames(query(context).ToQueryString().Replace("\r\n", "\n")));
    }

    /// <summary>
    /// EF Core 8 and 9 name a captured variable <c>term_0</c>, EF Core 10 names it <c>term</c>. Renames the former to
    /// the latter so the exact-KQL expectations hold on every target framework.
    /// </summary>
    private static string NormalizeParameterNames(string kql)
    {
        foreach (Match m in Regex.Matches(kql, @"^-- (?<full>(?<name>\w+?)_\d+)='", RegexOptions.Multiline))
            kql = Regex.Replace(kql, $@"\b{m.Groups["full"].Value}\b", m.Groups["name"].Value);

        return kql;
    }

    [Fact]
    public void Culture_overloads_and_char_overloads_fail_loudly()
    {
        // Kusto's tolower/toupper are culture-invariant; the CultureInfo overloads are
        // deliberately not translated so the culture is never silently dropped. The char
        // overloads are separate MethodInfos with different semantics and stay unhandled too.
        using var context = CreateContext();
        var culture = CultureInfo.InvariantCulture;

        Assert.Throws<NotSupportedException>(
            () => context.Properties.Where(p => p.AssociationName.ToLower(culture) == "cams").ToQueryString());
        Assert.Throws<NotSupportedException>(
            () => context.Properties.Where(p => p.AssociationName.ToUpper(culture) == "CAMS").ToQueryString());
        Assert.Throws<NotSupportedException>(
            () => context.Properties.Where(p => p.AssociationName.IndexOf('@') > 0).ToQueryString());
        Assert.Throws<NotSupportedException>(
            () => context.Properties.Where(p => p.AssociationName.Trim('x') == "CAMS").ToQueryString());
    }

    private static PropertyTestContext CreateContext()
    {
        var options = new DbContextOptionsBuilder<PropertyTestContext>()
            .UseKusto(ClusterUrl, Database)
            .Options;

        return new PropertyTestContext(options);
    }

    private sealed class PropertyTestContext(DbContextOptions<PropertyTestContext> options) : DbContext(options)
    {
        public DbSet<PropertyEntity> Properties => Set<PropertyEntity>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<PropertyEntity>(b =>
            {
                b.ToTable("Property");
                b.HasKey(p => p.ListingKey);
                b.Property(p => p.AssociationName);
                b.Property(p => p.Note);
                b.Property(p => p.Nickname);
            });
        }
    }

    private sealed class PropertyEntity
    {
        public string ListingKey { get; set; } = string.Empty;
        public string AssociationName { get; set; } = string.Empty;
        public string? Note { get; set; }
        public string? Nickname { get; set; }
    }
}
