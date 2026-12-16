using System.Collections;
using EFCore.Kusto.ConformanceTests.Model;

namespace EFCore.Kusto.ConformanceTests.Corpus;

/// <summary>
/// One LINQ query, written once against <see cref="IShop"/> so it runs both through the provider and in memory.
/// </summary>
/// <param name="Name">Unique name, used as the test case name.</param>
/// <param name="Query">The query. Projects to plain values or anonymous types, never entities with navigations.</param>
/// <param name="Ordered">True when the query has a total ordering, so row order is compared too.</param>
/// <param name="KnownIssue">
/// Set when the provider is known to get this query wrong. The tests then expect a failure, and fail once the
/// query starts working so the marker gets removed.
/// </param>
public sealed record QueryCase(string Name, Func<IShop, IQueryable> Query, bool Ordered, string? KnownIssue = null)
{
    public override string ToString() => Name;

    public List<object?> Run(IShop shop) => ((IEnumerable)Query(shop)).Cast<object?>().ToList();
}

/// <summary>A query ending in a scalar operator (Count, Any, Sum...), which only exists as an executed result.</summary>
public sealed record ScalarCase(string Name, Func<IShop, object> Query, string? KnownIssue = null)
{
    public override string ToString() => Name;
}

public static class QueryCorpus
{
    public static IEnumerable<object[]> Queries => All.Select(c => new object[] { c });
    public static IEnumerable<object[]> Scalars => AllScalars.Select(c => new object[] { c });

    private static QueryCase Q(string name, Func<IShop, IQueryable> query, bool ordered = true, string? knownIssue = null)
        => new(name, query, ordered, knownIssue);

    public static readonly IReadOnlyList<QueryCase> All = BuildQueries();
    public static readonly IReadOnlyList<ScalarCase> AllScalars = BuildScalars();

    private static List<QueryCase> BuildQueries()
    {
        var city = "Karachi";
        var ids = new long[] { 2, 3, 5, 8 };
        var since = new DateTime(2025, 1, 15, 0, 0, 0, DateTimeKind.Utc);
        var shippedAfter = new DateOnly(2025, 1, 20);
        var top = 2;
        var skip = 3;
        var term = "o";

        return new List<QueryCase>
        {
            // Filtering
            Q("where_constant", s => s.Customers.Where(c => c.City == "Lahore").OrderBy(c => c.Id).Select(c => new { c.Id, c.Name })),
            Q("where_parameter", s => s.Customers.Where(c => c.City == city).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_constant_with_quote", s => s.Customers.Where(c => c.Name == "O\"Brien").Select(c => c.Id)),
            Q("where_constant_with_backslash", s => s.Customers.Where(c => c.City == "back\\slash").OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_constant_non_ascii", s => s.Customers.Where(c => c.City == "Zoë").OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_empty_string", s => s.Customers.Where(c => c.City == "").OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_and_or_not", s => s.Customers.Where(c => (c.Tier == 1 || c.Tier == 2) && !c.IsActive).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_bool_column", s => s.Customers.Where(c => c.IsActive).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_nullable_is_null", s => s.Orders.Where(o => o.Discount == null).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_nullable_not_null", s => s.Orders.Where(o => o.Priority != null).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_nullable_compare", s => s.Orders.Where(o => o.Discount > 0.06).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_in_list", s => s.Customers.Where(c => ids.Contains(c.Id)).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_not_in_list", s => s.Customers.Where(c => !ids.Contains(c.Id)).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_datetime", s => s.Orders.Where(o => o.CreatedAt >= since).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_datetime_constant", s => s.Orders.Where(o => o.CreatedAt >= new DateTime(2025, 1, 15, 0, 0, 0, DateTimeKind.Utc)).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_dateonly", s => s.Orders.Where(o => o.ShippedOn > shippedAfter).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_dateonly_constant", s => s.Orders.Where(o => o.ShippedOn > new DateOnly(2025, 1, 20)).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_decimal", s => s.Orders.Where(o => o.Total > 25.5m).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_guid", s => s.Products.Where(p => p.Ref == new Guid(4, 0, 0, new byte[8])).Select(p => p.Id)),
            Q("where_string_contains", s => s.Orders.Where(o => o.Name.Contains("10")).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_string_starts_ends", s => s.Orders.Where(o => o.Code.StartsWith("O") && o.Code.EndsWith("1")).OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_case_sensitive_equals", s => s.Orders.Where(o => o.Status == "open").OrderBy(o => o.Id).Select(o => o.Id)),
            Q("where_tolower_contains", s => s.Customers.Where(c => c.Name.ToLower().Contains("o")).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_tolower_contains_parameter", s => s.Customers.Where(c => c.Name.ToLower().Contains(term)).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_toupper_equals", s => s.Customers.Where(c => c.City.ToUpper() == "LAHORE").OrderBy(c => c.Id).Select(c => c.Id)),
            // Customer 7's city is "  Karachi  ", so only a working Trim() matches it.
            Q("where_trim_equals", s => s.Customers.Where(c => c.City.Trim() == "Karachi").OrderBy(c => c.Id).Select(c => c.Id)),
            // "Customer 10".."Customer 12" are the only names longer than 10 characters.
            Q("where_length", s => s.Customers.Where(c => c.Name.Length > 10).OrderBy(c => c.Id).Select(c => c.Id)),
            // Statuses include both "open" and "Open".
            Q("where_tolower_status", s => s.Orders.Where(o => o.Status.ToLower() == "open").OrderBy(o => o.Id).Select(o => o.Id)),
            Q("order_by_tolower_status", s => s.Orders.OrderBy(o => o.Status.ToLower()).ThenBy(o => o.Id).Select(o => o.Id)),
            // Code is always like "C001", so Substring stays in range; City includes "", where C# throws and Kusto does not.
            Q("where_substring", s => s.Customers.Where(c => c.Code.Substring(1) == "001").OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_substring_length", s => s.Customers.Where(c => c.Code.Substring(1, 2) == "00").OrderBy(c => c.Id).Select(c => c.Id)),
            // "Customer 1", "Customer 10".. have their first '1' at index 9; no name contains "zzz".
            Q("where_indexof_position", s => s.Customers.Where(c => c.Name.IndexOf("1") == 9).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_indexof_not_found", s => s.Customers.Where(c => c.Name.IndexOf("zzz") == -1).OrderBy(c => c.Id).Select(c => c.Id)),

            // The values themselves, row by row, including the awkward cities ("Zoë", a backslash, a quote, padding).
            // String results skip the empty city: the provider reads "" back as null, which select_empty_string shows.
            Q("select_tolower", s => s.Customers.Where(c => c.City != "").OrderBy(c => c.Id).Select(c => new { c.Id, Lower = c.City.ToLower() })),
            Q("select_toupper", s => s.Customers.Where(c => c.City != "").OrderBy(c => c.Id).Select(c => new { c.Id, Upper = c.City.ToUpper() })),
            Q("select_trim", s => s.Customers.Where(c => c.City != "").OrderBy(c => c.Id).Select(c => new { c.Id, Trimmed = c.City.Trim() })),
            // Nickname is a nullable string, which is the shape OData concat() and ?? run into: EF wraps a nullable
            // operand so a missing value counts as "". Customers 2, 4, 7, 9 and 12 have none.
            Q("where_nullable_string_is_null", s => s.Customers.Where(c => c.Nickname == null).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_nullable_string_not_null", s => s.Customers.Where(c => c.Nickname != null).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("select_nullable_string", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, c.Nickname })),
            Q("select_coalesce_string", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Nick = c.Nickname ?? "none" })),
            Q("select_concat_nullable", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Label = c.Name + c.Nickname })),
            Q("select_concat_nullable_middle", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Label = c.Code + "/" + c.Nickname + "/" + c.Name })),
            Q("where_concat_nullable_equals", s => s.Customers.Where(c => c.Name + c.Nickname == "Customer 5Bob").OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_tolower_nullable", s => s.Customers.Where(c => c.Nickname != null && c.Nickname.ToLower() == "zed").OrderBy(c => c.Id).Select(c => c.Id)),
            Q("where_length_nullable", s => s.Customers.Where(c => c.Nickname != null && c.Nickname.Length > 3).OrderBy(c => c.Id).Select(c => c.Id)),
            Q("select_empty_string", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, c.City }),
                knownIssue: "an empty string is read back as null (KustoDataReader.GetString maps \"\" to null); no issue filed yet"),
            Q("select_length", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Length = c.City.Length })),
            Q("select_indexof", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Index = c.City.IndexOf("a") })),
            Q("select_substring", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Part = c.Code.Substring(1, 2) })),

            // Projection
            Q("select_arithmetic", s => s.OrderLines.OrderBy(l => l.Id).Select(l => new { l.Id, Amount = l.Price * l.Quantity, Double = l.Quantity * 2 })),
            Q("select_conditional", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Level = c.Tier > 1 ? "gold" : "standard" })),
            Q("select_coalesce", s => s.Orders.OrderBy(o => o.Id).Select(o => new { o.Id, D = o.Discount ?? 0.0 })),
            Q("select_string_concat", s => s.Customers.OrderBy(c => c.Id).Select(c => new { c.Id, Label = c.Code + "-" + c.Name })),
            Q("select_date_part", s => s.Orders.OrderBy(o => o.Id).Select(o => new { o.Id, o.CreatedAt.Year, o.CreatedAt.Month, o.CreatedAt.Day })),

            // Ordering and paging
            Q("order_by_multiple", s => s.Orders.OrderBy(o => o.CustomerId).ThenByDescending(o => o.Total).ThenBy(o => o.Id).Select(o => o.Id)),
            Q("skip_take", s => s.Orders.OrderBy(o => o.Id).Skip(skip).Take(top * 2).Select(o => o.Id)),
            Q("take_constant", s => s.Products.OrderByDescending(p => p.Price).ThenBy(p => p.Id).Take(3).Select(p => p.Id)),

            // Aggregation
            Q("group_by_count_sum", s => s.Orders.GroupBy(o => o.CustomerId)
                .Select(g => new { CustomerId = g.Key, Count = g.Count(), Sum = g.Sum(o => o.Total), Max = g.Max(o => o.Total) }), ordered: false),
            Q("group_by_two_keys", s => s.Orders.GroupBy(o => new { o.CustomerId, o.Status })
                .Select(g => new { g.Key.CustomerId, g.Key.Status, Count = g.Count() }), ordered: false),
            Q("group_by_having", s => s.Orders.GroupBy(o => o.Status).Where(g => g.Count() > 5).Select(g => g.Key), ordered: false),
            // String functions as group keys and inside aggregates: the summarize path is separate from where/select.
            // "open" and "Open" fall into one group once lowered.
            Q("group_by_tolower_key", s => s.Orders.GroupBy(o => o.Status.ToLower()).Select(g => new { Status = g.Key, Count = g.Count() }), ordered: false),
            Q("group_by_length_key", s => s.Customers.GroupBy(c => c.Name.Length).Select(g => new { Length = g.Key, Count = g.Count() }), ordered: false),
            Q("group_by_max_length", s => s.Customers.GroupBy(c => c.Tier).Select(g => new { Tier = g.Key, Longest = g.Max(c => c.Name.Length) }), ordered: false),
            Q("group_by_sum_length", s => s.Customers.GroupBy(c => c.Tier).Select(g => new { Tier = g.Key, Total = g.Sum(c => c.Name.Length) }), ordered: false),
            Q("group_by_nullable_string_key", s => s.Customers.GroupBy(c => c.Nickname).Select(g => new { Nick = g.Key, Count = g.Count() }), ordered: false),
            Q("distinct", s => s.Orders.Select(o => o.Status).Distinct(), ordered: false, knownIssue: "#10 Distinct() is dropped"),

            // Joins: Name, Code and CreatedAt exist on both sides.
            Q("join_inner_same_named_columns", s => s.Orders.Join(s.Customers, o => o.CustomerId, c => c.Id,
                    (o, c) => new { OrderId = o.Id, CustomerId = c.Id, OrderName = o.Name, CustomerName = c.Name, c.City, OrderCode = o.Code, CustomerCode = c.Code }),
                ordered: false, knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("join_filter_on_right_same_named", s => s.Orders.Join(s.Customers, o => o.CustomerId, c => c.Id, (o, c) => new { o, c })
                    .Where(x => x.c.Name == "O\"Brien").Select(x => x.o.Id),
                ordered: false, knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("join_on_non_key_same_named", s => s.Orders.Join(s.Customers, o => o.Code, c => c.Code, (o, c) => new { o.Id, CustomerId = c.Id }),
                ordered: false, knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("left_join", s => s.Customers
                    .GroupJoin(s.Orders, c => c.Id, o => o.CustomerId, (c, os) => new { c, os })
                    .SelectMany(x => x.os.DefaultIfEmpty(), (x, o) => new { CustomerId = x.c.Id, OrderId = o == null ? (long?)null : o.Id }),
                ordered: false, knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("reference_navigation", s => s.Orders.Where(o => o.Customer!.City == "Lahore").OrderBy(o => o.Id).Select(o => new { o.Id, o.Customer!.Tier })),
            Q("two_hop_navigation", s => s.OrderLines.Where(l => l.Order!.Customer!.Tier == 2).OrderBy(l => l.Id).Select(l => new { l.Id, l.Product!.Category })),

            // Per-parent collections (APPLY and per-group limits)
            Q("collection_top_per_parent", s => s.Customers.OrderBy(c => c.Id)
                .Select(c => new { c.Id, Top = c.Orders.OrderByDescending(o => o.Total).ThenBy(o => o.Id).Take(2).Select(o => o.Id).ToList() }),
                knownIssue: "#23 row numbering skips its sort; also #3"),
            Q("collection_top_per_parent_paged", s => s.Customers.OrderBy(c => c.Id).Skip(2).Take(4)
                .Select(c => new { c.Id, Top = c.Orders.OrderBy(o => o.Id).Take(top).Select(o => new { o.Id, o.Total }).ToList() }),
                knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("collection_filtered_parent", s => s.Customers.Where(c => c.Tier == 1).OrderBy(c => c.Id)
                .Select(c => new { c.Id, Top = c.Orders.OrderBy(o => o.Id).Take(1).Select(o => o.Id).ToList() }),
                knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("collection_two_expands", s => s.Orders.OrderBy(o => o.Id).Take(5)
                .Select(o => new { o.Id, Lines = o.Lines.OrderBy(l => l.Id).Take(1).Select(l => l.Id).ToList(), o.Customer!.Name }),
                knownIssue: "#3 right side's same-named columns read the left side's"),
            Q("first_per_group", s => s.Orders.GroupBy(o => o.CustomerId).Select(g => g.OrderBy(o => o.Total).ThenBy(o => o.Id).First().Id), ordered: false,
                knownIssue: "#16 First() per group becomes a scalar subquery Kusto can't run"),
            Q("select_many_take", s => s.Customers.SelectMany(c => c.Orders.OrderBy(o => o.Id).Take(1)).Select(o => o.Id), ordered: false,
                knownIssue: "#3 right side's same-named columns read the left side's"),

            // Subqueries
            Q("where_any_children", s => s.Customers.Where(c => c.Orders.Any(o => o.Status == "shipped")).OrderBy(c => c.Id).Select(c => c.Id),
                knownIssue: "#9 Any() inside Where produces invalid KQL"),
            Q("where_contains_subquery", s => s.Customers.Where(c => s.Orders.Where(o => o.Total > 40m).Select(o => o.CustomerId).Contains(c.Id))
                .OrderBy(c => c.Id).Select(c => c.Id), knownIssue: "#12 Contains over a subquery crashes"),
        };
    }

    private static List<ScalarCase> BuildScalars()
    {
        var city = "Lahore";
        return new List<ScalarCase>
        {
            new("count_all", s => s.Orders.Count()),
            new("count_filtered", s => s.Orders.Count(o => o.Status == "open")),
            new("any_true", s => s.Customers.Any(c => c.City == city)),
            new("any_false", s => s.Customers.Any(c => c.City == "Nowhere")),
            new("sum", s => s.OrderLines.Sum(l => l.Quantity)),
            new("max_name_length", s => s.Customers.Max(c => c.Name.Length)),
            new("sum_name_length", s => s.Customers.Sum(c => c.Name.Length)),
            new("max_decimal", s => s.Orders.Max(o => o.Total)),
            new("min_datetime", s => s.Orders.Min(o => o.CreatedAt)),
        };
    }
}
