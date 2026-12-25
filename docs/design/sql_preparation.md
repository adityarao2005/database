# Local SQL preparation

`local-engine::query` uses `sqlparser` with `GenericDialect` to parse exactly one
statement, then lowers the supported syntax into engine-owned types. Upstream
AST nodes never cross the preparation or storage boundary. Parsing a feature
successfully does not imply that the local engine supports it: lowering returns
`ExecutionError::UnsupportedFeature` for unsupported syntax rather than dropping
clauses. Empty input, multiple statements, malformed SQL, duplicate target
columns, and inconsistent VALUES widths return `InvalidQuery`.

This is a preparation API. `LocalConnectionHandle::execute`, expression type
checking/evaluation, logical optimization, and physical execution remain pending.
The previous no-op optimizer placeholders have been removed until a logical
planning representation exists. A prepared statement is not yet executable.

## Entry points

- `prepare_query(sql)` returns a `PreparedQuery` containing a name-based
  `Statement` and the number of required parameters. It checks supported syntax
  and request-local structure without accessing storage.
- `prepare_query_with_catalog::<SM>(sql, transaction)` additionally validates
  SELECT/INSERT/UPDATE/DELETE against metadata visible through that transaction's
  `CatalogRead` implementation. It checks relation names, column references,
  aliases, INSERT widths, and assignment targets. It rejects writes to views and
  column references inside VALUES. DDL currently receives syntax validation only;
  existence checks, stable-ID binding, dependencies, and schema mutation belong
  to later catalog/execution work.
- `prepared.validate_parameters(values)` checks parameter count, rejects
  non-finite floats, and requires LIMIT/OFFSET parameters to be nonnegative
  integers. Other parameter types need expression-context checking later.
- `decode_query(sql)` preserves the original classification interface, returning
  DQL/DDL/DML after full syntax lowering, with string errors for compatibility.

Preparation never changes transaction state or writes storage. The eventual
execution caller must apply the connection's rollback/aborted-transaction policy
when any preparation, catalog, parameter, or execution step fails.

## Supported syntax

| Statement | Initial subset |
| --- | --- |
| SELECT | Zero or one named relation; optional table alias; expressions, output aliases, `*`, and `alias.*`; WHERE; ORDER BY with ASC/DESC and NULLS FIRST/LAST; LIMIT/OFFSET with a nonnegative integer or parameter. |
| INSERT | One table, optional distinct target-column list, one or more equally sized VALUES rows. Omitted columns still require complete-row assembly before storage writes. |
| UPDATE | One table with an optional alias, distinct scalar assignment targets, optional WHERE. |
| DELETE | One table with an optional alias, optional WHERE. |
| CREATE TABLE | Optional IF NOT EXISTS, nonempty distinct column list, optional NULL/NOT NULL. Produces `storage::schema::CreateTable` directly. |
| DROP | One TABLE/INDEX/VIEW, optional IF EXISTS, RESTRICT semantics. |
| ALTER TABLE | RENAME TO and RENAME COLUMN only. |

Expressions include qualified/unqualified columns, NULL, Boolean/string/numeric
literals, parameters, parentheses, unary `+`/`-`/`NOT`, binary arithmetic,
comparisons, `AND`/`OR`, and `IS [NOT] NULL`. Integer literals must fit signed
64-bit values; floating-point literals must be finite. SQL NULL semantics and
runtime arithmetic errors must be handled by the future evaluator.

Supported creation types map to `engine::helpers::DataType`: INT/INTEGER/BIGINT,
REAL/FLOAT/DOUBLE/DOUBLE PRECISION without precision modifiers, BOOL/BOOLEAN,
DATE, TIME without precision or zone, CHAR/CHARACTER(n), and
VARCHAR/CHARACTER VARYING/CHAR VARYING(n). Character lengths must be explicitly
positive and have no unit modifier. Numeric precision, defaults, keys, checks,
referential constraints, and vendor-specific table options are rejected for now.

Joins, multiple FROM sources, subqueries, CTEs, set operations, DISTINCT,
aggregates/functions, GROUP BY/HAVING, windows, casts, IN/BETWEEN/LIKE,
INSERT SELECT, RETURNING, upserts, CREATE INDEX/VIEW, and CASCADE are deferred.
Numeric ORDER BY positions are rejected. Catalog validation accepts a unique bare
output alias in ORDER BY; aliases embedded in expressions are not resolved as
output aliases. Ordinary view metadata can be read for name validation, but view
query expansion/execution is still pending.

## Identifiers and parameters

The initial SQL identifier policy folds unquoted identifiers to lowercase and
preserves double-quoted identifiers exactly. Comparisons against stored names are
exact. Schema/catalog-qualified names and other quote styles are rejected. A
table alias hides the original table name in column qualification. Storage API
callers supplying definitions directly must use the same names they intend SQL
to resolve; preparation does not rewrite existing metadata.

Use either positional `?` parameters (one value per occurrence in SQL order) or
numbered `$1`, `$2`, ... parameters. Numbered parameters can repeat or appear out
of order, but their distinct indices must form a contiguous sequence beginning
at one. Styles cannot mix. Named parameters, `$0`, leading-zero indices, missing
indices, and overflowing indices return `InvalidParameters`. The lowered
`Expression::Parameter` contains a zero-based value index. Values remain separate
from the SQL string.

```sql
CREATE TABLE users (id INT NOT NULL, name VARCHAR(80));
SELECT u.id, u.name AS label FROM users AS u
  WHERE u.id >= $1 AND u.name IS NOT NULL
  ORDER BY label LIMIT $2;
INSERT INTO users (id, name) VALUES (?, ?), (?, ?);
UPDATE users SET name = ? WHERE id = ?;
DELETE FROM users WHERE id = $1;
```

Each example is prepared individually. Tests cover syntax lowering, explicit
rejections, parameter indexing and arity, identifier normalization, and catalog
validation against the in-memory provider's uncommitted schema and rollback.
