using System.Globalization;
using System.Linq.Expressions;
using EFCore.Kusto.Query.Internal;
using EFCore.Kusto.Storage;
using Kusto.Cloud.Platform.Utils;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using Microsoft.EntityFrameworkCore.Storage;

namespace EFCore.Kusto.Query;

public sealed class KustoQuerySqlGenerator(QuerySqlGeneratorDependencies deps, bool treatNullAsEmpty = false)
    : QuerySqlGenerator(deps)
{
    private int _selectDepth;
    private readonly OuterApplyPartitionHandler _outerApplyHandler = new();
    private int _takeAliasCount;
    private static readonly Dictionary<string, string> _sqlToKqlAggregate = new(StringComparer.Ordinal)
    {
        ["MAX"] = "max",
        ["MIN"] = "min",
        ["SUM"] = "sum",
        ["AVG"] = "avg",
        ["AVERAGE"] = "avg",
        ["COUNT"] = "count",
        ["LONGCOUNT"] = "count",
    };


    // MAIN ENTRY
    protected override Expression VisitSelect(SelectExpression select)
    {
        bool isNested = _selectDepth > 0;
        _selectDepth++;

        if (isNested)
        {
            Sql.Append("(");
            Sql.AppendLine();
        }

        var outerKeySemiJoin = _outerApplyHandler.IsActive && select.Predicate != null
            && !ReferenceEquals(_outerApplyHandler.GetCleanedPredicate(select.Predicate), select.Predicate)
            && _outerApplyHandler.WriteOuterKeySemiJoinStart(Sql);
        WriteFrom(select);
        WriteWhere(select);
        if (outerKeySemiJoin)
            _outerApplyHandler.WriteOuterKeySemiJoinEnd(Sql);

        if (IsPlainCountStarQuery(select))
        {
            Sql.AppendLine();
            Sql.Append("| count");
        }
        else
        {
            if (select.GroupBy.Count > 0 || select.Projection.Any(p => ContainsAggregate(p.Expression)))
                WriteSummarizeFromGroupBy(select);
            WriteOrderBy(select);
            if (_outerApplyHandler.IsActive)
                WriteTake(select);
            WriteProjection(select);
            WriteSkip(select);
            if (!_outerApplyHandler.IsActive)
                WriteTake(select);
        }

        if (isNested)
        {
            Sql.AppendLine();
            Sql.Append(")");
        }

        _selectDepth--;
        return select;
    }

    /// <summary>
    /// True for a whole-set <c>Count()</c>/<c>LongCount()</c> query with no
    /// GroupBy: a single <c>COUNT(*)</c> projection and no ordering/paging.
    /// These translate directly to Kusto's <c>| count</c> shorthand instead
    /// of the general <c>| summarize ... | project ...</c> aggregate shape,
    /// which needs a GroupBy (or at least an aliased column) to be
    /// meaningful.
    /// </summary>
    private static bool IsPlainCountStarQuery(SelectExpression select)
        => select.GroupBy.Count == 0
           && select.Projection.Count == 1
           && select.Orderings.Count == 0
           && select.Offset == null
           && select.Limit == null
           && IsCountStar(select.Projection[0].Expression);

    private static bool IsCountStar(SqlExpression expr)
    {
        if (expr is SqlFunctionExpression { Name: "COALESCE" } coalesce && coalesce.Arguments?.Count > 0)
            expr = coalesce.Arguments[0];

        return expr is SqlFunctionExpression { Name: "COUNT", Arguments: { Count: 1 } args }
               && args[0] is SqlFragmentExpression { Sql: "*" };
    }

    // ============================================================
    // SUMMARIZE — EF GroupBy SelectExpression path
    // ============================================================

    private void WriteSummarizeFromGroupBy(SelectExpression select)
    {
        Sql.AppendLine();
        Sql.Append("| summarize");

        var aliases = ResolveAliases(select);
        bool first = true;
        for (int i = 0; i < select.Projection.Count; i++)
        {
            var proj = select.Projection[i];
            if (!ContainsAggregate(proj.Expression)
                || select.GroupBy.Any(k => ReferenceEquals(k, proj.Expression) || k.Equals(proj.Expression)))
                continue;

            Sql.Append(first ? " " : ", ");
            first = false;
            Sql.Append(aliases[i]);
            Sql.Append(" = ");
            Visit(proj.Expression);
        }

        if (select.GroupBy.Count > 0)
        {
            Sql.Append(" by ");
            for (int i = 0; i < select.GroupBy.Count; i++)
            {
                if (i > 0) Sql.Append(", ");
                Visit(select.GroupBy[i]);
            }
        }
    }

    /// <summary>
    /// Emits aggregate SqlFunctionExpressions in their KQL form. Recognises
    /// <c>MAX/MIN/SUM/AVG(arg)</c>, the <c>COALESCE(&lt;agg&gt;, default)</c>
    /// wrapper EF inserts for non-nullable results, and the three COUNT shapes
    /// (<c>COUNT(*)</c>, <c>COUNT(CASE WHEN p THEN 1 END)</c>,
    /// <c>COUNT(DISTINCT col)</c>). Non-aggregate function calls fall through
    /// to the base implementation.
    /// </summary>
    protected override Expression VisitExtension(Expression node)
    {
        if (node is KustoStringOperatorExpression op)
        {
            Sql.Append("(");
            Visit(op.Operand);
            Sql.Append($" {op.KustoOperator} ");
            Visit(op.Pattern);
            Sql.Append(")");
            return node;
        }

        return base.VisitExtension(node);
    }

    protected override Expression VisitSqlFunction(SqlFunctionExpression fn)
    {
        if (fn.Name == "COALESCE" && fn.Arguments?.Count > 0
                                  && fn.Arguments[0] is SqlFunctionExpression coalesced
                                  && _sqlToKqlAggregate.ContainsKey(coalesced.Name))
            return Visit(coalesced);

        // Kusto function names are case-sensitive: EF's uppercase COALESCE is `coalesce`.
        if (fn.Name == "COALESCE" && fn.Arguments is { Count: > 0 })
        {
            Sql.Append("coalesce(");
            for (var i = 0; i < fn.Arguments.Count; i++)
            {
                if (i > 0) Sql.Append(", ");
                Visit(fn.Arguments[i]);
            }

            Sql.Append(")");
            return fn;
        }

        if (!_sqlToKqlAggregate.TryGetValue(fn.Name, out var kql))
            return base.VisitSqlFunction(fn);

        if (kql == "count")
        {
            var arg = fn.Arguments?.Count == 1 ? fn.Arguments[0] : null;
            switch (arg)
            {
                case CaseExpression { Operand: null, WhenClauses: { Count: 1 } w } when IsLiteralOne(w[0].Result):
                    Sql.Append("countif(");
                    Visit(w[0].Test);
                    Sql.Append(")");
                    return fn;
                case DistinctExpression de:
                    Sql.Append("dcount(");
                    Visit(de.Operand);
                    Sql.Append(")");
                    return fn;
                default:
                    Sql.Append("count()");
                    return fn;
            }
        }

        Sql.Append(kql);
        Sql.Append("(");
        for (int i = 0; i < fn.Arguments!.Count; i++)
        {
            if (i > 0) Sql.Append(", ");
            Visit(fn.Arguments[i]);
        }
        Sql.Append(")");
        return fn;
    }

    /// <summary>
    /// True if the expression tree contains any aggregate function call —
    /// either directly, inside a wrapper like <c>COALESCE(SUM(x), 0)</c>, or
    /// composed with binary/unary/case nodes (e.g. <c>SUM(x) * 2</c>,
    /// <c>MAX(x) - MIN(x)</c>). Used by <c>WriteProjection</c> to decide
    /// whether a slot should emit just its alias (because the column was
    /// already produced on a preceding <c>| summarize</c> line) or the full
    /// <c>alias = expression</c> form.
    /// </summary>
    private static bool ContainsAggregate(SqlExpression expr) => expr switch
    {
        SqlFunctionExpression fn when _sqlToKqlAggregate.ContainsKey(fn.Name) => true,
        SqlFunctionExpression fn => fn.Arguments?.Any(ContainsAggregate) ?? false,
        SqlBinaryExpression b => ContainsAggregate(b.Left) || ContainsAggregate(b.Right),
        SqlUnaryExpression u => ContainsAggregate(u.Operand),
        CaseExpression c =>
            c.WhenClauses.Any(w => ContainsAggregate(w.Result))
            || (c.ElseResult != null && ContainsAggregate(c.ElseResult)),
        _ => false,
    };

    /// <summary>
    /// Alias for a projection slot on the <c>| summarize</c> line: EF's
    /// supplied alias, or a Kusto-style fallback synthesized from the
    /// projection's outer aggregate (e.g. <c>sum_Amount</c>).
    /// </summary>
    private static string AliasFor(ProjectionExpression proj)
    {
        if (!string.IsNullOrEmpty(proj.Alias)) return proj.Alias;
        return AliasHint(proj.Expression) ?? "Value";
    }

    /// <summary>
    /// Suggested column name for an unaliased aggregate projection, or null
    /// if the expression isn't an aggregate at its outer layer.
    /// </summary>
    private static string? AliasHint(SqlExpression expr)
    {
        if (expr is not SqlFunctionExpression fn) return null;
        if (fn.Name == "COALESCE" && fn.Arguments?.Count > 0)
            return AliasHint(fn.Arguments[0]);
        if (!_sqlToKqlAggregate.TryGetValue(fn.Name, out var kql)) return null;

        if (kql == "count" && fn.Arguments?.Count == 1)
        {
            if (fn.Arguments[0] is DistinctExpression { Operand: ColumnExpression dc })
                return "dcount_" + dc.Name;
            if (fn.Arguments[0] is CaseExpression) return "countif_";
        }

        var col = fn.Arguments?.Count > 0 && fn.Arguments[0] is ColumnExpression c ? c.Name : "";
        return kql + "_" + col;
    }

    /// <summary>
    /// Final, unique column name for each projection slot (null when the slot
    /// is unaliased). Shared by the <c>| summarize</c>, <c>| project</c> and
    /// <c>| order by</c> lines so they agree even when EF hands over repeated
    /// aliases (e.g. OData's <c>Name</c>/<c>Value</c> containers).
    /// </summary>
    private static string?[] ResolveAliases(SelectExpression select)
    {
        var used = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var result = new string?[select.Projection.Count];
        for (int i = 0; i < result.Length; i++)
        {
            var proj = select.Projection[i];
            var alias = ContainsAggregate(proj.Expression) ? AliasFor(proj) : proj.Alias;
            result[i] = alias.IsNullOrEmpty() ? null : MakeUniqueAlias(alias, used);
        }

        return result;
    }

    /// <summary>
    /// <c>Equals</c>, falling back to a structural function-name/argument comparison: EF's
    /// ordering copy of an aggregate (e.g. <c>COUNT(*)</c>) is not always <c>Equals</c> to the
    /// projected one even though it is the same call.
    /// </summary>
    private static bool IsSameExpression(SqlExpression a, SqlExpression b)
        => ReferenceEquals(a, b)
           || a.Equals(b)
           || (a is SqlFunctionExpression fa && b is SqlFunctionExpression fb
               && fa.Name == fb.Name
               && fa.Arguments?.Count == fb.Arguments?.Count
               && (fa.Arguments ?? []).Zip(fb.Arguments ?? [], IsSameExpression).All(same => same))
           || (a is SqlFragmentExpression ra && b is SqlFragmentExpression rb && ra.Sql == rb.Sql);

    private static bool TryFindAggregateProjectionAlias(
        SelectExpression select, SqlExpression ordering, out string? alias)
    {
        var aliases = ResolveAliases(select);
        for (int i = 0; i < select.Projection.Count; i++)
        {
            var proj = select.Projection[i];
            if (AliasHint(proj.Expression) == null) continue;
            if (IsSameExpression(proj.Expression, ordering))
            {
                alias = aliases[i];
                return true;
            }
        }

        alias = null;
        return false;
    }

    private static bool IsLiteralOne(SqlExpression expr)
        => expr is SqlConstantExpression { Value: int i } && i == 1;

    // ============================================================
    // FROM clause
    // ============================================================

    private void WriteFrom(SelectExpression select)
    {
        if (select.Tables.Count == 0)
        {
            return;
        }

        if (select.Tables.Count == 1)
        {
            WriteSingleFrom(select.Tables[0]);
            return;
        }

        WriteJoinedFrom(select);
    }

    private void WriteSingleFrom(TableExpressionBase table)
    {
        switch (table)
        {
            case TableExpression t:
                Sql.Append(t.Table.Name);
                break;

            case FromSqlExpression f:
                Sql.Append("(");
                Sql.Append(f.Sql);
                Sql.Append(")");
                break;

            case SelectExpression nested when !_outerApplyHandler.IsActive && MatchTopNPerGroup(nested) is { } topN:
                Sql.Append("(");
                Sql.AppendLine();
                WriteTopNPerGroup(nested, topN, null, null);
                Sql.AppendLine();
                Sql.Append(")");
                break;

            case SelectExpression nested:
                VisitSelect(nested);
                break;

            case PredicateJoinExpressionBase left:
                WriteSingleFrom(left.Table);
                break;

            case OuterApplyExpression outerApply:
                WriteSingleFrom(outerApply.Table);
                break;

            case CrossApplyExpression crossApply:
                WriteSingleFrom(crossApply.Table);
                break;

            default:
                throw new NotSupportedException($"Unsupported table expression: {table.GetType().Name}");
        }
    }

    private void WriteJoinedFrom(SelectExpression select)
    {
        // LEFT side (first table)
        var left = select.Tables[0];
        WriteSingleFrom(left);

        var restrictable = select.Tables
            .Select(t => !_outerApplyHandler.IsActive && t is PredicateJoinExpressionBase join ? MatchRestrictableJoin(join, left) : null)
            .ToList();
        var anyRestrictable = restrictable.Any(t => t != null);
        var outerAlias = anyRestrictable && left is SelectExpression ? $"__take{_takeAliasCount++}" : null;
        if (outerAlias != null)
        {
            Sql.AppendLine();
            Sql.Append($"| as hint.materialized=true {outerAlias}");
        }
        var parentFilter = anyRestrictable && left is TableExpression && select.Predicate != null
                           && ReferencesOnly(select.Predicate, left.Alias!)
            ? select.Predicate
            : null;
        Action? writeParentKeys = outerAlias != null
            ? () => Sql.Append(outerAlias)
            : parentFilter != null
                ? () =>
                {
                    Sql.Append(((TableExpression)left).Table.Name + " | where ");
                    Visit(parentFilter);
                }
                : null;

        // assume all additional tables are joined in order (EF patterns)
        for (int i = 1; i < select.Tables.Count; i++)
        {
            var right = select.Tables[i];

            var joinKind = right switch
            {
                InnerJoinExpression => "inner",
                LeftJoinExpression => "leftouter",
                CrossApplyExpression => "inner",
#if NET10_0_OR_GREATER
                RightJoinExpression => "rightouter",
#endif
                _ when _outerApplyHandler.IsApplyJoin(right) => "leftouter",
                _ => throw new NotSupportedException($"Unsupported join expression: {right.GetType().Name}")
            };

            if (_outerApplyHandler.IsApplyJoin(right) && left is SelectExpression)
                _outerApplyHandler.WriteOuterBinding(Sql);
            else if (_outerApplyHandler.IsApplyJoin(right) && left is TableExpression table && select.Predicate != null
                     && ReferencesOnly(select.Predicate, left.Alias!))
                _outerApplyHandler.SetOuterKeys(() =>
                {
                    Sql.Append(table.Table.Name + " | where ");
                    Visit(select.Predicate);
                });

            Sql.AppendLine();
            Sql.Append($"| join kind={joinKind} (");

            if (right is PredicateJoinExpressionBase join)
            {
                if (restrictable[i] is { } r && writeParentKeys != null)
                {
                    Sql.AppendLine();
                    WriteTopNPerGroup((SelectExpression)join.Table, r.topN, writeParentKeys, r.outerKey);
                    Sql.AppendLine();
                }
                else
                    WriteSingleFrom(right);
                Sql.Append(") on ");
                WriteJoinPredicate(join.JoinPredicate);
            }
            else
            {
                _outerApplyHandler.ProcessApplyJoin(right, Sql, WriteSingleFrom, WriteJoinPredicate);
            }
        }
    }

    private readonly record struct TopNPerGroup(
        SelectExpression Numbered, RowNumberExpression RowNumber, string Partition, string RowAlias, SqlExpression RowFilter);

    /// <summary>
    /// Matches a per-group window filtered on the row number alone, e.g. first N or Skip/Take per group:
    /// <c>SELECT cols FROM (SELECT cols, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ...) AS row ...) WHERE &lt;row filter&gt;</c>,
    /// which can be computed inside a partition instead of numbering every row of the table.
    /// </summary>
    private static TopNPerGroup? MatchTopNPerGroup(SelectExpression filtered)
    {
        if (filtered is not { Tables.Count: 1, Orderings.Count: 0, Limit: null, Offset: null, GroupBy.Count: 0, Predicate: not null }
            || filtered.Tables[0] is not SelectExpression { Orderings.Count: 0, Limit: null, Offset: null, GroupBy.Count: 0 } numbered
            || numbered.Projection.LastOrDefault() is not { Expression: RowNumberExpression { Orderings.Count: > 0, Partitions.Count: 1 } rowNumber } rowProjection
            || rowNumber.Partitions[0] is not ColumnExpression partition
            || !ReferencesOnlyColumn(filtered.Predicate, numbered.Alias!, rowProjection.Alias)
            || filtered.Projection.Any(p => p.Expression is not ColumnExpression)
            || numbered.Projection.SkipLast(1).Any(p => p.Expression is not ColumnExpression c || c.Name != p.Alias))
            return null;

        return new TopNPerGroup(numbered, rowNumber, partition.Name, rowProjection.Alias, filtered.Predicate);
    }

    /// <summary>
    /// Matches a join whose right side is a first-N-per-group keyed by the join column, so the right side
    /// can be restricted to the left side's keys before grouping: rows with other keys can't match the join.
    /// </summary>
    private static (TopNPerGroup topN, string outerKey)? MatchRestrictableJoin(PredicateJoinExpressionBase join, TableExpressionBase left)
    {
        if (join is not (LeftJoinExpression or InnerJoinExpression)
            || join.JoinPredicate is not SqlBinaryExpression { OperatorType: ExpressionType.Equal, Left: ColumnExpression outer, Right: ColumnExpression inner }
            || outer.TableAlias != left.Alias || inner.TableAlias != join.Table.Alias
            || join.Table is not SelectExpression filtered
            || MatchTopNPerGroup(filtered) is not { } topN
            || topN.Partition != inner.Name)
            return null;

        return (topN, outer.Name);
    }

    /// <summary>
    /// Writes a first-N-per-group as <c>partition by k (order by ... | take n)</c>. When
    /// <paramref name="writeParentKeys"/> is given, the rows are first restricted to those keys, with the
    /// keys on the left of the join because Kusto expects the smaller side there.
    /// </summary>
    private void WriteTopNPerGroup(SelectExpression filtered, TopNPerGroup topN, Action? writeParentKeys, string? outerKey)
    {
        if (writeParentKeys != null)
        {
            Sql.Append("(");
            writeParentKeys();
            Sql.Append($" | project {outerKey})");
            Sql.AppendLine();
            Sql.Append("| join kind=rightsemi (");
            Sql.AppendLine();
        }
        WriteFrom(topN.Numbered);
        WriteWhere(topN.Numbered);
        if (writeParentKeys != null)
        {
            Sql.AppendLine();
            Sql.Append($") on $left.{outerKey} == $right.{topN.Partition}");
        }
        Sql.AppendLine();
        Sql.Append($"| partition hint.strategy=native by {topN.Partition} (order by ");
        WriteOrderings(topN.RowNumber.Orderings);
        if (topN.RowFilter is SqlBinaryExpression { OperatorType: ExpressionType.LessThanOrEqual, Left: ColumnExpression, Right: var limit }
            && ReadsNoColumns(limit))
        {
            Sql.Append(" | take ");
            Visit(limit);
        }
        else
        {
            Sql.Append($" | extend {topN.RowAlias} = row_number() | where ");
            Visit(topN.RowFilter);
            Sql.Append($" | project-away {topN.RowAlias}");
        }
        Sql.Append(")");
        WriteProjection(filtered);
    }

    private void WriteOrderings(IReadOnlyList<OrderingExpression> orderings)
    {
        for (var i = 0; i < orderings.Count; i++)
        {
            if (i > 0)
                Sql.Append(", ");
            Visit(orderings[i].Expression);
            Sql.Append(orderings[i].IsAscending ? " asc" : " desc");
        }
    }

    /// <summary>
    /// <c>| order by</c> for a <c>ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)</c>: partitions first, so each
    /// group is contiguous and <see cref="WriteRowNumber"/> can restart at group boundaries.
    /// </summary>
    private void WriteRowNumberOrder(RowNumberExpression rowNumber)
    {
        if (rowNumber.Partitions.Count == 0 && rowNumber.Orderings.Count == 0)
        {
            Sql.Append("| serialize ");
            return;
        }

        Sql.Append("| order by ");
        for (var i = 0; i < rowNumber.Partitions.Count; i++)
        {
            if (i > 0)
                Sql.Append(", ");
            Visit(rowNumber.Partitions[i]);
            Sql.Append(" asc");
        }
        if (rowNumber.Partitions.Count > 0 && rowNumber.Orderings.Count > 0)
            Sql.Append(", ");
        WriteOrderings(rowNumber.Orderings);
    }

    private void WriteRowNumber(RowNumberExpression rowNumber)
    {
        if (rowNumber.Partitions.Count == 0)
        {
            Sql.Append("row_number()");
            return;
        }

        // Restart when any partition value differs from the previous row's, nulls included.
        Sql.Append("row_number(1, ");
        for (var i = 0; i < rowNumber.Partitions.Count; i++)
        {
            if (i > 0)
                Sql.Append(" or ");
            var p = rowNumber.Partitions[i];
            Sql.Append("isnull(prev(");
            Visit(p);
            Sql.Append(")) != isnull(");
            Visit(p);
            Sql.Append(") or (isnotnull(");
            Visit(p);
            Sql.Append(") and prev(");
            Visit(p);
            Sql.Append(") != ");
            Visit(p);
            Sql.Append(")");
        }
        Sql.Append(")");
    }

    private static bool ReferencesOnly(SqlExpression expression, string tableAlias)
    {
        var columns = new ColumnCollector();
        columns.Visit(expression);
        return !columns.HasSubquery && columns.Columns.All(c => c.TableAlias == tableAlias);
    }

    /// <summary>True when the only columns <paramref name="expression"/> reads are <c>tableAlias.column</c> (none at all also counts).</summary>
    private static bool ReferencesOnlyColumn(SqlExpression expression, string tableAlias, string column)
    {
        var columns = new ColumnCollector();
        columns.Visit(expression);
        return !columns.HasSubquery && columns.Columns.All(c => c.TableAlias == tableAlias && c.Name == column);
    }

    private static bool ReadsNoColumns(SqlExpression expression)
    {
        var columns = new ColumnCollector();
        columns.Visit(expression);
        return !columns.HasSubquery && columns.Columns.Count == 0;
    }

    private sealed class ColumnCollector : ExpressionVisitor
    {
        public List<ColumnExpression> Columns { get; } = new();
        public bool HasSubquery { get; private set; }

        protected override Expression VisitExtension(Expression node)
        {
            if (node is ColumnExpression column)
            {
                Columns.Add(column);
                return node;
            }

            if (node is SelectExpression)
            {
                HasSubquery = true;
                return node;
            }

            return base.VisitExtension(node);
        }
    }

    private void WriteJoinPredicate(SqlExpression predicate)
    {
        if (predicate is SqlBinaryExpression b && b.OperatorType == ExpressionType.Equal)
        {
            // left
            WriteJoinSide(b.Left, isLeft: true);

            Sql.Append(" == ");

            // right
            WriteJoinSide(b.Right, isLeft: false);
        }
        else
        {
            throw new NotSupportedException("Unsupported join predicate");
        }
    }

    private void WriteJoinSide(SqlExpression expr, bool isLeft)
    {
        // EF uses ColumnExpression for join keys
        if (expr is ColumnExpression c)
        {
            Sql.Append(isLeft ? "$left." : "$right.");
            Sql.Append(c.Name);
            return;
        }

        throw new NotSupportedException($"Unsupported join key expression: {expr.GetType().Name}");
    }

    // ============================================================
    // WHERE
    // ============================================================
    private void WriteWhere(SelectExpression select)
    {
        if (select.Predicate == null)
            return;

        var predicateToRender = _outerApplyHandler.IsActive
            ? _outerApplyHandler.GetCleanedPredicate(select.Predicate)
            : select.Predicate;

        if (predicateToRender != null)
        {
            Sql.AppendLine();
            Sql.Append("| where ");
            Visit(predicateToRender);
        }
    }

    protected override Expression VisitSqlUnary(SqlUnaryExpression sqlUnaryExpression)
    {
        var useEmptyCheck = treatNullAsEmpty
            && sqlUnaryExpression.Operand.TypeMapping is StringTypeMapping;

        if (sqlUnaryExpression.OperatorType == ExpressionType.Equal)
        {
            Sql.Append(useEmptyCheck ? " isempty(" : " isnull(");
            Visit(sqlUnaryExpression.Operand);
            Sql.Append($") ");
            return sqlUnaryExpression;
        }

        if (sqlUnaryExpression.OperatorType == ExpressionType.NotEqual)
        {
            Sql.Append(useEmptyCheck ? " isnotempty(" : " isnotnull(");
            Visit(sqlUnaryExpression.Operand);
            Sql.Append($") ");
            return sqlUnaryExpression;
        }

        if (sqlUnaryExpression.OperatorType == ExpressionType.Not)
        {
            Sql.Append("not (");
            Visit(sqlUnaryExpression.Operand);
            Sql.Append(")");
            return sqlUnaryExpression;
        }

        if (sqlUnaryExpression.OperatorType == ExpressionType.Convert)
        {
            var storeType = sqlUnaryExpression.TypeMapping?.StoreType;
            if (storeType != null)
            {
                // KQL has no date type: `date` (DateOnly) is a datetime.
                var kqlType = storeType == "date" ? "datetime" : storeType;

                // Same store type on both sides: the conversion is a no-op in KQL.
                var operandType = sqlUnaryExpression.Operand.TypeMapping?.StoreType;
                if (operandType == storeType || operandType == kqlType)
                    return Visit(sqlUnaryExpression.Operand);

                Sql.Append("to" + kqlType + "(");
                Visit(sqlUnaryExpression.Operand);
                Sql.Append(")");
                return sqlUnaryExpression;
            }
        }

        return base.VisitSqlUnary(sqlUnaryExpression);
    }

    /// <summary>
    /// Translates SQL <c>CASE WHEN ... THEN ... ELSE ... END</c> emissions to
    /// their Kusto equivalents. Two-way searched CASE (one when-clause + an
    /// else) renders as <c>iif(cond, then, else)</c>; everything else renders
    /// as <c>case(p1, r1, p2, r2, ..., default)</c>. Simple CASE
    /// (<c>CASE x WHEN v THEN r</c>) is rewritten to its searched equivalent
    /// (<c>x == v</c> as the predicate). Missing else defaults to a bare
    /// <c>null</c> literal.
    /// </summary>
    protected override Expression VisitCase(CaseExpression caseExpression)
    {
        bool simple = caseExpression.Operand != null;

        if (!simple
            && caseExpression.WhenClauses.Count == 1
            && caseExpression.ElseResult != null)
        {
            Sql.Append("iif(");
            Visit(caseExpression.WhenClauses[0].Test);
            Sql.Append(", ");
            Visit(caseExpression.WhenClauses[0].Result);
            Sql.Append(", ");
            Visit(caseExpression.ElseResult);
            Sql.Append(")");
            return caseExpression;
        }

        Sql.Append("case(");
        for (int i = 0; i < caseExpression.WhenClauses.Count; i++)
        {
            if (i > 0) Sql.Append(", ");
            var w = caseExpression.WhenClauses[i];

            // Simple CASE: rewrite each WHEN value into a searched-equivalent
            // equality (`Operand == Test`) by constructing the binary
            // expression and letting VisitSqlBinary handle it — that path
            // owns provider-specific concerns (string strcmp, null handling,
            // precedence/parens).
            if (simple)
            {
                Visit(new SqlBinaryExpression(
                    ExpressionType.Equal,
                    caseExpression.Operand!,
                    w.Test,
                    typeof(bool),
                    typeMapping: null));
            }
            else
            {
                Visit(w.Test);
            }

            Sql.Append(", ");
            Visit(w.Result);
        }

        Sql.Append(", ");
        if (caseExpression.ElseResult != null)
            Visit(caseExpression.ElseResult);
        else
            AppendNullLiteral(caseExpression.Type);
        Sql.Append(")");

        return caseExpression;
    }

    protected override Expression VisitSqlBinary(SqlBinaryExpression sqlBinaryExpression)
    {
        var left = sqlBinaryExpression.Left;
        var right = sqlBinaryExpression.Right;
        var operatorType = sqlBinaryExpression.OperatorType;

        // Kusto's + does not concatenate strings; OData concat() reaches here as string Add.
        if (operatorType == ExpressionType.Add && sqlBinaryExpression.Type == typeof(string))
        {
            Sql.Append("strcat(");
            Visit(left);
            Sql.Append(", ");
            Visit(right);
            Sql.Append(")");
            return sqlBinaryExpression;
        }

        if (left.TypeMapping is StringTypeMapping && right.TypeMapping is StringTypeMapping)
        {
            string? op = operatorType switch
            {
                ExpressionType.GreaterThan => "> 0 ",
                ExpressionType.GreaterThanOrEqual => ">= 0 ",
                ExpressionType.LessThan => "< 0 ",
                ExpressionType.LessThanOrEqual => "<= 0 ",
                _ => null
            };

            if (op != null)
            {
                Sql.Append(" strcmp(");
                Visit(left);
                Sql.Append(", ");
                Visit(right);
                Sql.Append($") {op}");
                return sqlBinaryExpression;
            }
        }

        return base.VisitSqlBinary(sqlBinaryExpression);
    }

    // ============================================================
    // PROJECT
    // ============================================================
    private void WriteProjection(SelectExpression select)
    {
        if (select.Projection.Count == 0)
            return;

        bool rr = false;
        if (select.Projection.LastOrDefault().Expression is RowNumberExpression r)
        {
            rr = true;
            Sql.AppendLine();
            WriteRowNumberOrder(r);
        }

        Sql.AppendLine();
        Sql.Append("| project ");

        var aliases = ResolveAliases(select);

        for (int i = 0; i < select.Projection.Count; i++)
        {
            var proj = select.Projection[i];

            if (i > 0)
                Sql.Append(", ");

            // Aggregate-bearing slots were already emitted as `alias = func(...)`
            // on the preceding `| summarize` line; emit just the alias here.
            if (ContainsAggregate(proj.Expression))
            {
                Sql.Append(aliases[i]);
                continue;
            }

            if (aliases[i] != null)
                Sql.Append(aliases[i] + " = ");

            if (proj.Expression is RowNumberExpression rowNumber)
                WriteRowNumber(rowNumber);
            else
                Visit(proj.Expression);
            if (proj.Expression is ExistsExpression)
            {
                Sql.Append(" | count | project Exists = Count > 0");
            }
        }

        if (_outerApplyHandler.IsActive && _outerApplyHandler.JoinKeyColumn != null)
        {
            bool alreadyProjected = select.Projection.Any(p =>
                p.Expression is ColumnExpression col && col.Name == _outerApplyHandler.JoinKeyColumn);

            if (!alreadyProjected)
            {
                Sql.Append(", ");
                Sql.Append(_outerApplyHandler.JoinKeyColumn);
            }
        }
    }

    // ============================================================
    // ORDER BY
    // ============================================================
    private void WriteOrderBy(SelectExpression select)
    {
        if (select.Orderings.Count == 0)
            return;

        Sql.AppendLine();
        Sql.Append("| order by ");

        for (int i = 0; i < select.Orderings.Count; i++)
        {
            if (i > 0)
                Sql.Append(", ");

            var ord = select.Orderings[i];

            // After a `| summarize`, EF still puts the raw aggregate
            // SqlFunctionExpression (e.g. COALESCE(SUM(...), 0)) in
            // select.Orderings — visiting it would emit the SQL-shaped
            // function literal. Map it back to the projection alias that
            // sits on the | summarize line. For the non-GroupBy branch no
            // projection is an aggregate so this lookup always returns
            // false and emission falls through to Visit unchanged.
            if (TryFindAggregateProjectionAlias(select, ord.Expression, out var alias))
                Sql.Append(alias);
            else
                Visit(ord.Expression);

            Sql.Append(ord.IsAscending ? " asc" : " desc");
        }
    }

    // ============================================================
    // SKIP
    // ============================================================
    private void WriteSkip(SelectExpression select)
    {
        if (select.Offset == null)
            return;

        Sql.Append(", skip_index = row_number(1)");
        Sql.AppendLine();
        Sql.Append("| where skip_index > ");
        Visit(select.Offset);
    }

    // ============================================================
    // TAKE
    // ============================================================
    private void WriteTake(SelectExpression select)
    {
        if (select.Limit == null)
            return;

        if (_outerApplyHandler.IsActive)
        {
            _outerApplyHandler.WritePartitionTake(select.Limit, Sql, expr => Visit(expr));
            return;
        }

        Sql.AppendLine();
        Sql.Append("| take ");
        Visit(select.Limit);
    }

    private static string MakeUniqueAlias(string baseAlias, HashSet<string> usedAliases)
    {
        if (usedAliases.Add(baseAlias))
            return baseAlias;

        for (int i = 1;; i++)
        {
            var candidate = $"{baseAlias}_{i}";
            if (usedAliases.Add(candidate))
                return candidate;
        }
    }

    // ============================================================
    // Column
    // ============================================================
    protected override Expression VisitColumn(ColumnExpression column)
    {
        Sql.Append(column.Name);
        return column;
    }

    // ============================================================
    // SqlConstant → Kusto literal
    // ============================================================
    protected override Expression VisitSqlConstant(SqlConstantExpression c)
    {
        var value = ProviderValue(c);
        switch (value)
        {
            case null:
                AppendNullLiteral(c.Type);
                break;

            case sbyte or byte or short or ushort or int or uint or long or ulong or float or double or decimal:
                Sql.Append(Convert.ToString(value, CultureInfo.InvariantCulture));
                break;

            default:
                Sql.Append(KustoLiteral.Format(value, null));
                break;
        }

        return c;
    }

    private static object? ProviderValue(SqlConstantExpression constant)
        => constant.TypeMapping?.Converter is { } converter && converter.ModelClrType.IsInstanceOfType(constant.Value)
            ? converter.ConvertToProvider(constant.Value)
            : constant.Value;

    /// <summary>
    /// Appends the KQL null literal for <paramref name="clrType"/>. KQL has no bare <c>null</c>
    /// keyword — every null is typed (<c>int(null)</c>, <c>datetime(null)</c>, ...), and strings
    /// specifically can't hold null at all (falls back to <c>""</c>, matching <see cref="KustoLiteral"/>'s
    /// convention for the update/command paths).
    /// </summary>
    private void AppendNullLiteral(Type clrType)
        => Sql.Append(KustoLiteral.TypedNull(KqlTypeName(Nullable.GetUnderlyingType(clrType) ?? clrType)));

    private static string? KqlTypeName(Type clrType)
    {
        if (clrType == typeof(string)) return "string";
        if (clrType == typeof(Guid)) return "guid";
        if (clrType == typeof(bool)) return "bool";
        if (clrType == typeof(DateTime) || clrType == typeof(DateTimeOffset) || clrType == typeof(DateOnly)) return "datetime";
        if (clrType == typeof(int) || clrType == typeof(short) || clrType == typeof(byte) || clrType == typeof(sbyte) || clrType == typeof(ushort)) return "int";
        if (clrType == typeof(long) || clrType == typeof(uint) || clrType == typeof(ulong)) return "long";
        if (clrType == typeof(double) || clrType == typeof(float)) return "real";
        if (clrType == typeof(decimal)) return "decimal";
        if (clrType == typeof(TimeSpan) || clrType == typeof(TimeOnly)) return "timespan";
        return null;
    }

    // ============================================================
    // SqlParameter: add to parameters collection if not already present, then emit parameter name without EF's leading "__" prefix
    // ============================================================
    protected override Expression VisitSqlParameter(SqlParameterExpression sqlParameterExpression)
    {
        var name = sqlParameterExpression.Name;
        var existing = Sql.Parameters.FirstOrDefault(d => d.InvariantName == name);

        if (existing == null)
        {
            Sql.AddParameter(
                name,
                name,
                sqlParameterExpression.TypeMapping!,
                sqlParameterExpression.IsNullable);
        }

        Sql.Append(name.StartsWith("__") ? name.Substring(2) : name);
        return sqlParameterExpression;
    }

    protected override string GetOperator(SqlBinaryExpression binaryExpression)
    {
        switch (binaryExpression.OperatorType)
        {
            case ExpressionType.Equal:
                return " == ";
            case ExpressionType.And:
            case ExpressionType.AndAlso:
                return " and ";
            case ExpressionType.OrElse:
            case ExpressionType.Or:
                return " or ";
        }

        return base.GetOperator(binaryExpression);
    }

    protected override void GenerateIn(InExpression inExpression, bool negated)
    {
        Visit(inExpression.Item);
        Sql.Append(negated ? " !in (" : " in (");

        for (int i = 0; i < inExpression.Values.Count; i++)
        {
            if (i > 0)
                Sql.Append(", ");

            Visit(inExpression.Values[i]);
        }

        Sql.Append(")");
    }
}