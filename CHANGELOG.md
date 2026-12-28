# Changelog

## [0.4.1]
### Fixed
- Every Kusto database got its own EF Core internal service provider, with its own copy of the model, kept for the life of the process. After 20 databases EF Core raised `ManyServiceProvidersCreatedWarning`, which throws unless it is configured to log, so the 21st database's context failed. The provider cache key now ignores the cluster, database and credentials, which are read per context anyway, so any number of databases share one provider. `TreatNullAsEmpty` still gets its own, because it changes the generated queries.
- Constants built directly into an expression tree were written with `Convert.ToString`: a `DateOnly` became `01/01/2012`, a `DateTime` became `01/01/2012 13:30:00` and a `Guid` was written bare, and Kusto rejects all three (`Raw guid literals are not allowed`). Every constant is now written through `KustoLiteral`, the same as captured variables, with its type: `datetime(2012-01-01)`, `guid("...")`, `int(10)`, `real(0)`. The generated KQL for numeric constants changes, but it stays valid and means the same. This also fixes `x ?? 0.0`, which was written as `coalesce(x, 0)` and rejected because `0` is an integer. A value converter's provider value is written, not the model value.
- A batched update sends the changed values in a `dynamic({...})` bag, and Kusto types text inside it, so a GUID-shaped string was lowercased and an ISO date string was rewritten as a full datetime when assigned back to a `string` column. Text values are now stored exactly as written, the same as inserts.

## [0.4.0]
### Added
- `ToLower()`, `ToUpper()`, `Trim()`, `Substring(int)`, `Substring(int, int)`, `IndexOf(string)` and `string.Length` now translate to `tolower`, `toupper`, `trim`, `substring`, `indexof` and `strlen`. These are the OData `tolower`, `toupper`, `trim`, `substring`, `indexof` and `length` filter functions, which used to fail with "Expression not translatable to Kusto", including inside `contains(tolower(x), 'y')` and `$orderby`. The `CultureInfo` and `char` overloads are not translated and still throw, because Kusto's `tolower` and `toupper` are culture-invariant.
- `UseNoAuthentication()` on `KustoDbContextOptionsBuilder` sends no credentials, for endpoints without authentication such as the local Kusto emulator. The Kusto client refuses to send a token over plain HTTP, so the emulator was unreachable before. It clears any credentials set earlier.

### Fixed
- String concatenation (OData `concat()`, `string.Concat` and `+` on strings) was written as `COALESCE(a, '') + COALESCE(b, '')`, which Kusto rejects. It is now `strcat(coalesce(a, ""), coalesce(b, ""))`.
- `??` on a string was written as the uppercase SQL `COALESCE(...)`, which Kusto does not know. It is now the lowercase `coalesce(...)`.

## [0.3.7]
### Fixed
- `Any()` threw "Sequence contains no elements" when nothing matched, because the query returned no row and EF's shaper expects exactly one. It now always returns a single bool row, `false` when nothing matches.
- String constants in KQL were written as `"{value}"` without escaping, so a quote, backslash or newline in the value produced invalid or altered KQL. They are now escaped.

## [0.3.6]
### Fixed
- Per-group limits (a `Take` inside a grouped or per-parent subquery) numbered rows across the whole result and could drop their `row <= n` filter. Rows are now numbered within each group and the filter is kept.
- APPLY partitions used `top N by` with several sort columns, which Kusto rejects. They now sort by every ordering, then `take N`.
- The APPLY restriction added in 0.3.5 joined with `kind=leftsemi`, holding the whole child table in memory, which could fail with `E_LOW_MEMORY_CONDITION`. The parent's keys are now on the left (`join kind=rightsemi`), so memory is bounded by the parent rows.

### Changed
- Per-group limits are computed inside a `partition hint.strategy=native` instead of numbering every row, and are restricted to the parent's keys before partitioning.
- APPLY over a filtered parent table (not only a paged one) is restricted to that parent's keys. The 0.3.5 entry's "page's parent keys" applies to any parent subquery, paged or not.

## [0.3.5]
### Fixed
- A collection `$expand` with a per-parent `$orderby`/`$top` (OUTER APPLY) on a paged parent sorted and partitioned the entire child table before joining it to the page, so a page of 4 parents could take ~90 s. The child side is now restricted to the page's parent keys (`join kind=leftsemi` against the materialized page) before partitioning.
- CROSS APPLY (`SelectMany` over a correlated subquery) was emitted as `join kind=leftouter`, so parents with no matching children were returned with an empty child row. It is now `join kind=inner`.
- CROSS APPLY dropped the subquery's `Take`, returning every child per parent. It now takes the first N per parent with `partition ... (top N by ...)`, like OUTER APPLY.
- APPLY subqueries projected their columns before partitioning, so a per-parent `top N` ordered by a column outside the projection produced invalid KQL. The partition is now written before the projection.

## [0.3.4]
### Fixed
- Inserted `DateOnly` and `TimeOnly` values were stored as null, because the insert payload sent them as JSON-encoded strings with embedded quotes (`"\"2026-01-01\""`), which Kusto can't parse. They are now sent as plain `2026-01-01` and `14:00:00.0000000` strings.
- `DateOnly` and `TimeOnly` KQL literals were formatted with the current culture, so under a non-Gregorian culture such as `th-TH` or `ar-SA` updates, key predicates and query parameters wrote or matched the wrong date. They are now formatted with the invariant culture.

## [0.3.3]
### Fixed
- Batched updates failed when a column was set to null, because the changes bag contained typed nulls such as `guid(null)`, `datetime(null)` or `bool(null)`, which Kusto's `dynamic` literals don't accept. Those are now sent as `null`; `long(null)`, `real(null)` and `dynamic(null)` are kept.

## [0.3.2]
### Fixed
- Batched updates failed when an `int` or `decimal` column changed, because the changes bag contained `int(...)` and `decimal(...)` literals, which Kusto's `dynamic` literals don't accept. Those values are now sent as bare numbers.
- Reading an `int` property threw when Kusto returned the column as another numeric type. The value is now converted to `int`.

## [0.3.1]
### Changed
- Batched updates now send each changed value as a typed KQL literal (`datetime(...)`, `decimal(...)`, ...) instead of a JSON-serialized value, so dates and decimals keep their Kusto type.

### Fixed
- OData `$apply` aggregates generated invalid KQL. `aggregate(...)` with several aggregates, `groupby(...)` with `aggregate(...)`, and `$count` failed with `Duplicate column name(s): Name, Value` or `Syntax error: Expected: ,`, because OData's repeated `Name`/`Value` result columns and its constant `Name` projections were written straight into `| summarize`. Constants no longer appear in the aggregate list, and every result column gets a unique name shared by the `summarize`, `project` and `order by` lines.
- Type conversions inside queries were emitted as SQL `CAST(x AS type)`, which Kusto rejects. They now emit the KQL conversion functions (`todecimal`, `toreal`, `tolong`, `toint`, `tostring`, `tobool`, `todatetime`, `toguid`), and a conversion between identical types is dropped. A `DateOnly` conversion maps to `datetime`, since KQL has no date type.
- `GroupBy(...).OrderBy(g => g.Count())` (and `LongCount()`) placed before `Select` emitted `order by count()`, which is invalid KQL, instead of the aggregate's column name.
- `decimal` results wider than .NET's `decimal` (for example `avg` over a `decimal` column, which Kusto returns with up to 34 digits) threw `Conversion overflows.`. They are now rounded to 28 digits; values that already fit keep full precision.

## [0.3.0]
### Added
- Date/time component members now translate to their Kusto equivalents on `DateTime`, `DateOnly` and `DateTimeOffset`: `Year`, `Month`, `Day`, `DayOfYear`, `Hour`, `Minute`, `Second`, `Millisecond`, `Date` and `DayOfWeek`. Previously any predicate using one failed with `NotSupportedException`, notably OData `$filter` date comparisons, which are rewritten as `Year * 10000 + Month * 100 + Day > @param`.

### Changed
- **Breaking:** `Guid` properties now map to Kusto's native `guid` type instead of `string`, and new migrations create `guid` columns. Tables created by earlier versions with a `string` column for a `Guid` property must be altered or recreated: reading such a column into a `Guid` property fails, because the reader cannot cast a `string` column to `Guid`.
- Batched updates now send the changed values as an inline `datatable` joined on the key, instead of one `union` leg per row. The old shape grew the query-operator count with the batch size: 1000 rows became a ~470 KB command with 1000 legs, measured at ~35 s and ~30 CPU-seconds against a 443-column table; the same batch now takes ~2 s and ~1 CPU-second. Each row carries only the columns it changed, and any column it does not mention keeps its live value, so two rows in one batch may change different columns without overwriting each other. `bag_has_key` is used rather than a null check so that clearing a column stays distinguishable from leaving it alone.
- Batched updates are split into `.update` commands that each stay within a maximum length, instead of one command that Kusto rejected with `SYN0009` once it passed 2,097,152 characters. A command takes as many rows as fit and the rest continue in the next one, so a batch just over the limit becomes one full command and a small one. The maximum is set with `UseMaxUpdateCommandLength` and defaults to 2,095,674: Kusto measures an `.update` command as 454 characters plus the table name's length longer than its text, so a command of exactly 2,097,152 is still rejected, and 2,095,674 stays within the limit for any table name up to Kusto's 1,024-character maximum. The commands are not transactional: if one fails, the ones before it stay applied, and the `DbUpdateException` lists the entries of the failed command.

### Fixed
- `Any(predicate)`/`All(predicate)` over a shadow array-column property now accept any mix of `==` and `!=` leaves against constants (`Any(a => a == x || a != y)`, `All(a => a != x && a == y)`). Previously these shapes threw `NotSupportedException`.
- `byte[]` values were written into KQL literals as a JSON array (`[1,2,3]`) instead of base64, which is what the reader decodes.
- `net8.0` only: the transitive `Microsoft.Extensions.Caching.Memory` (8.0.0) and `Microsoft.Bcl.Memory` (9.0.0), both with known high-severity advisories, are now pinned to patched versions (8.0.1 and 9.0.14).

## [0.2.11]
### Fixed
- `Any(predicate)`/`All(predicate)` over a shadow array-column property (`EF.Property<T>(entity, "col").AsQueryable().Any/All(...)`) silently discarded the predicate whenever it wasn't a single equality/inequality against one constant, collapsing to "array is non-empty" regardless of what the predicate actually checked. Compound predicates (`Any(a => a == x || a == y)`, `All(a => a != x && a != y)`) now translate correctly into repeated array-membership checks; anything outside that shape (mixed `&&`/`||`, ranges, method calls) now throws `NotSupportedException` instead of silently returning the wrong answer.
- `Queryable.Contains` over the same shadow array-column property mis-typed a parameterized non-`string` value (e.g. a captured `int`), binding it with `DbType = String` instead of its correct type.

## [0.2.10]
### Fixed
- `string.Contains`/`StartsWith`/`EndsWith` (the plain single-`string`-argument overloads) now translate to Kusto's native `contains_cs`/`startswith_cs`/`endswith_cs` operators. Previously unsupported: the call fell through untranslated, throwing `NotSupportedException` — notably breaking OData's `$filter=contains(...)` (and `startswith`/`endswith`) query functions. The `_cs` (case-sensitive) operator variants are used to match C#'s case-sensitive default semantics and this provider's existing case-sensitive `==`/`strcmp`-based comparisons; Kusto's plain `contains`/`startswith`/`endswith` are case-insensitive by default.

## [0.2.9]
### Fixed
- Batched deletes (e.g. `RemoveRange`) generated malformed KQL for 2+ rows due to an unbalanced parenthesis in `AppendDeleteOperation`.

## [0.2.8]
### Added
- `string.IsNullOrEmpty`/`IsNullOrWhiteSpace` now translate to `isempty()`/`isempty(trim(...))`. Previously unsupported: the call fell through to EF Core's default expansion (`IsNull(x) OR x == ""`), which this provider's null handling collapsed into a bare `x == ""`, silently missing rows where the column was actually null.
- Opt-in `UseIsEmptyForStringIsNull()` on `KustoDbContextOptionsBuilder`: when enabled, `x.Field == null` / `!= null` on a string-typed operand generates `isempty()`/`isnotempty()` instead of `isnull()`/`isnotnull()`. A Kusto string column can never actually hold a database null, so `isnull()` is structurally always false for one — this switches to Kusto's own recommended idiom instead. Disabled by default; existing `isnull`/`isnotnull` behavior is unchanged unless called.

### Fixed
- KQL has no bare `null` keyword. Null literals reached through a constant or `CASE` branch (e.g. a ternary with an explicit `null` arm) previously rendered as the literal text `null`, which Kusto doesn't recognize. These now render as typed nulls (`int(null)`, `datetime(null)`, `guid(null)`, ...); strings fall back to `""`, since a Kusto string can't represent null at all.

## [0.2.7]
### Added
- Support for inner and right joins (previously only left join was translated).

### Fixed
- `DbType.Decimal` was mapped to Kusto's `real` (binary floating-point) type instead of `decimal`, which could silently lose precision on decimal parameters.
- Control-command routing (`.show`/`.drop`/etc. vs. a query) is now decided once from the provider's own pristine command text, before any `DbCommandInterceptor` can mutate it — closing a gap where a header-prepending interceptor could cause a control command to be misrouted as a query. Commands created outside the EF Core pipeline (e.g. via `DbConnection.CreateCommand()` directly) keep the original execution-time text-sniffing fallback.
- Unrecognized join expression types now throw `NotSupportedException` instead of silently being translated as a left join.

## [0.2.6]
### Fixed
- Regression for count translation introduced in 0.2.3.

## [0.2.5]
### Added
- Multi-targeting for `net8.0`, `net9.0` and `net10.0`, building against EF Core 8, 9 and 10 respectively. EF Core 8 support is retained unchanged.

### Fixed
- Adapted to the EF Core 9 migrations API: `HistoryRepository`'s database-lock members (a no-op lock, since Kusto has no advisory-lock primitive) and the new `IMigrationCommandExecutor` overloads.
- Adapted to the EF Core 10 `RelationalCommand` `logCommandText` constructor parameter.
- Query-parameter rendering now strips the captured-variable `__` prefix only when present, so translation works on EF Core 10 (which dropped the prefix) as well as EF Core 8/9.

## [0.2.4]
### Added
- Experimental EF Core migrations support: schema operations translate to KQL control commands (`.create-merge table`, `.alter-merge table`, `.drop`, `.rename`), with applied migrations tracked in an `EFMigrationsHistory` table. Non-transactional; `.alter column type=` clears column data; relational-only constructs (indexes, FKs, constraints, sequences) are no-ops.

## [0.2.3]
### Added
- `GroupBy` → KQL `summarize` translation. `Sum`/`Min`/`Max`/`Average`/`Count`/`LongCount`, `Count(predicate)` → `countif`, `Distinct().Count()` → `dcount`. Composite keys, multi-aggregate projections, and aggregate-alias `OrderBy` supported.
- Conditional `?:` translation → `iif` (two-way) and `case` (multi-way), including inside aggregates.

### Fixed
- Parameter substitution now emits proper typed KQL literals (strings, dates, GUIDs, nulls were all broken under raw `ToString()`).

## [0.2.2]
### Fixed
- `KustoQuerySqlGenerator` when the same parameter is used multiple times in a query.

## [0.2.1]
### Added
- Support for Hex strings in byte arrays. 

## [0.2.0]
### Added
- Support for `Any` 

## [0.1.9]
### Added
- Support for OUTER APPLY and CROSS APPLY.

## [0.1.8]
### Fixed
- Inequality comparisons on strings.

## [0.1.7]
### Fixed
- `not` operator translation
- Duplicate column issue in joins

### Added
- Support for `Contains`

## [0.1.6]
### Fixed
- NULL handling in PATCH requests.
- String escaping in PATCH requests.

## [0.1.5]
### Optimized
- `.update` command to use less nesting and support larger batches

## [0.1.4]
### Fixed
- `COUNT(*)` regression resulting from `KustoQuerySqlGenerator.WriteProjection` refactor

## [0.1.3]
### Added
- Support for `DateOnly` type translation

## [0.1.2]
### Added
- Write command batching per entity/table

## [0.1.1]
### Added
- Update support via Kusto `.update table` commands

## [0.1.0]
- Initial release (read-only query support)
