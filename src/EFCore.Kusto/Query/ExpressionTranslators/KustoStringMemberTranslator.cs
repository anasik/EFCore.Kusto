using System.Reflection;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;

namespace EFCore.Kusto.Query.ExpressionTranslators;

/// <summary>
/// Translates <see cref="string.Length"/> to Kusto's <c>strlen()</c>. Without this, OData's
/// <c>length()</c> filter function fails with
/// <c>NotSupportedException: Expression not translatable to Kusto: ...Length...</c>.
/// </summary>
public sealed class KustoStringMemberTranslator(ISqlExpressionFactory sqlExpressionFactory) : IMemberTranslator
{
    public SqlExpression? Translate(
        SqlExpression? instance,
        MemberInfo member,
        Type returnType,
        IDiagnosticsLogger<DbLoggerCategory.Query> logger)
        => instance is not null && member.DeclaringType == typeof(string) && member.Name == nameof(string.Length)
            ? sqlExpressionFactory.Function(
                "strlen",
                new[] { instance },
                nullable: true,
                argumentsPropagateNullability: new[] { true },
                returnType)
            : null;
}
