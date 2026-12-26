# Local SQL preparation and execution

`local-engine::query` uses `sqlparser` with `GenericDialect` to parse exactly one
statement, then lowers the supported syntax into engine-owned types. Upstream
AST nodes never cross the preparation or storage boundary. Parsing a feature
successfully does not imply that the local engine supports it: lowering returns
`ExecutionError::UnsupportedFeature` for unsupported syntax rather than dropping
clauses. Empty input, multiple statements, malformed SQL, duplicate target
columns, and inconsistent VALUES widths return `InvalidQuery`.

Preparation APIs remain separate from execution. `LocalConnectionHandle::execute`
uses them to validate SQL and parameters, bind expressions to ordered columns,
check types, and execute against the active storage transaction. SELECT uses conservative index selection; cost-based optimization remains deferred.

## Entry points

- `prepare_query(sql)` returns a `PreparedQuery` containing a name-based
  `Statement` and the number of required parameters. It checks supported syntax
  and request-local structure without accessing storage.
- `prepare_query_with_catalog::<SM>(sql, transaction)` additionally validates
  SELECT/INSERT/UPDATE/DELETE against metadata visible through that transaction's
  `CatalogRead` implementation. It checks relation names, column references,
  aliases, INSERT widths, and assignment targets. It rejects writes to views and
  column references inside VALUES. DDL currently receives syntax validation only;
  existence checks, stable-ID binding, dependencies, and schema mutation happen
  in the executor.
- `prepared.validate_parameters(values)` checks parameter count, rejects
  non-finite floats, and requires LIMIT/OFFSET parameters to be nonnegative
  integers. The executor checks other parameter types in their expression and
  assignment contexts.
- `decode_query(sql)` preserves the original classification interface, returning
  DQL/DDL/DML after full syntax lowering, with string errors for compatibility.

Preparation never changes transaction state or writes storage. Connection
execution applies the rollback/aborted-transaction policy when preparation,
catalog, parameter, or execution work fails.

## Supported syntax

| Statement | Initial subset |
| --- | --- |
| SELECT | Zero or one named relation; optional table alias; expressions, output aliases, `*`, and `alias.*`; WHERE; ORDER BY with ASC/DESC and NULLS FIRST/LAST; LIMIT/OFFSET with a nonnegative integer or parameter. |
| INSERT | One table, optional distinct target-column list, one or more equally sized VALUES rows. Omitted columns become NULL and must permit NULL. |
| UPDATE | One table with an optional alias, distinct scalar assignment targets, optional WHERE. |
| DELETE | One table with an optional alias, optional WHERE. |
| CREATE TABLE | Optional IF NOT EXISTS, nonempty distinct column list, optional NULL/NOT NULL; column/table PRIMARY KEY and UNIQUE, including named and composite keys. |
| DROP | One TABLE/INDEX/VIEW, optional IF EXISTS, RESTRICT semantics. |
| CREATE INDEX | Optional UNIQUE and IF NOT EXISTS; a name, one table, and a nonempty list of distinct column names. |
| ALTER TABLE | RENAME TO and RENAME COLUMN only. |

Expressions include qualified/unqualified columns, NULL, Boolean/string/numeric
literals, parameters, parentheses, unary `+`/`-`/`NOT`, binary arithmetic,
comparisons, `AND`/`OR`, and `IS [NOT] NULL`. Integer literals must fit signed
64-bit values; floating-point literals must be finite. The evaluator implements
SQL NULL propagation and three-valued Boolean logic, and reports arithmetic
overflow and division by zero as execution errors.

Supported creation types map to `engine::helpers::DataType`: INT/INTEGER/BIGINT,
REAL/FLOAT/DOUBLE/DOUBLE PRECISION without precision modifiers, BOOL/BOOLEAN,
DATE, TIME without precision or zone, CHAR/CHARACTER(n), and
VARCHAR/CHARACTER VARYING/CHAR VARYING(n). Character lengths must be explicitly
positive and have no unit modifier. Numeric precision, defaults, checks,
referential constraints, and vendor-specific table options are rejected for now.

PRIMARY KEY implies NOT NULL on all key columns; explicit NULL conflicts are
rejected. Only one primary key is allowed. Key columns must exist and be distinct;
constraint names must be distinct within a table. Unnamed constraints receive
collision-free internal names. UNIQUE permits repeated NULLs, including composite
keys containing any NULL. NULLS DISTINCT is accepted; NULLS NOT DISTINCT,
deferrability, expression keys, index methods/options, and key ordering modifiers
are rejected. Preparation validates the complete definition before execution;
table and constraint installation share the statement's storage transaction.
A failure aborts an explicit transaction or rolls back autocommit.

Index names use a separate database-wide namespace. CREATE UNIQUE INDEX validates
existing data and enforces subsequent writes, with the same NULL behavior as
UNIQUE. IF NOT EXISTS is a no-op for an existing index name. DROP INDEX supports
IF EXISTS; dropping an index does not remove a separately declared key constraint.
Table/column renames retain index IDs and bindings; dropping a table removes its
owned indexes. Index definitions and mutations commit or roll back with rows.

Joins, multiple FROM sources, subqueries, CTEs, set operations, DISTINCT,
aggregates/functions, GROUP BY/HAVING, windows, casts, IN/BETWEEN/LIKE,
INSERT SELECT, RETURNING, upserts, CREATE VIEW, and CASCADE are deferred.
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

## Execution

The public `Executable::execute` path on `Client` connections and transaction
guards supports SELECT, INSERT VALUES, UPDATE, DELETE, basic CREATE TABLE,
DROP TABLE, and table/column renames. DROP VIEW is delegated when the storage
provider supports views, but view expansion for SELECT remains unsupported.
CREATE/DROP INDEX and key constraints work with both storage providers. Neither
provider supports views.

SELECT can use a full index key, equality on leading columns, or a bound on the
next column, extracted from AND-connected column/constant comparisons (including
parameters and reversed comparisons). The full predicate is still evaluated on
every candidate. OR, computed column expressions, NULL lookups, and mixed numeric
lookup types fall back to a table scan. There is no implicit cast of index bounds
that could lose numeric precision. Contradictory bounds return no matches, rather
than a storage error. Index access does not replace ORDER BY sorting and carries
no SQL ordering guarantee. UPDATE and DELETE currently scan.

Expression binding and predicate/assignment type checking happen before scanning,
including for empty tables and mutations that match no rows. Values must match
column types, with integer-to-float assignment promotion permitted. Numeric
arithmetic promotes mixed integer/float operands to float; integer division
truncates toward zero. Mixed numeric comparisons preserve integer precision.
Text comparisons use Rust string ordering, without locale collation. CHAR and
VARCHAR enforce maximum Unicode character counts; CHAR does not add padding.
DATE and TIME values can be supplied as typed parameters. String-to-date/time
casts and other implicit conversions are not implemented.

Only TRUE qualifies a row for WHERE; FALSE and NULL both exclude it. AND/OR use
three-valued logic with short circuit evaluation, while all operand types are
still checked during binding. UPDATE evaluates every assignment against the
original row. INSERT and UPDATE build and validate complete tuples before issuing
one batched storage write; DELETE first collects matching row IDs. DML returns
an affected-row count, including zero for no matches. Provider constraints remain
authoritative, and storage constraint errors map to `ConstraintViolation`.

SELECT exposes ordered names and inferred types through `RowSet::columns()`, even
for empty results and LIMIT 0. Aliases override names; wildcard/bare columns use
catalog names, unnamed expressions use `exprN`, and null-only expressions use
`DataType::Null`. Duplicate names are retained. WHERE/OFFSET/LIMIT on unordered
queries operate incrementally, and LIMIT stops scanning early. Results without
ORDER BY have no guaranteed order.

ORDER BY uses bounded batches and two-way disk merging. Default ordering is NULLS
LAST for ascending and NULLS FIRST for descending. Bare output aliases can be
used in ORDER BY. Results are stored in temporary files and read one row at a
time, without result-sized vectors/channels or a background runtime/producer.
Files close and are removed on EOF, close, failure, or drop. Results can outlive
their transaction/connection and remain readable while later statements run.
Storage/expression errors occur during execute; later file-read errors are
terminal stream errors. Delivery failures abort the originating explicit
transaction if it has not completed; old results cannot poison new transactions.
See [result delivery](./result_delivery.md) for bounds, alternatives, lifecycle,
and failure tests. Temporary disk I/O is blocking; disk usage scales with result
size, and a single oversized row can exceed the sort batch byte target.

Each autocommit statement opens a storage transaction and commits before returning
success. Any failure rolls it back before the session is reusable. Explicit
transactions see their own writes and DDL, retain changes across successful
statements, and become aborted on any statement error. Subsequent SQL is rejected
until rollback. Attempting commit on an aborted transaction rolls back and returns
`TransactionError::InvalidState`, because the public commit consumes its guard.
Dropping an unfinished public transaction guard also rolls back.

Cancelling execution during a statement rolls back an implicit transaction or
leaves an explicit transaction aborted for cleanup. Cancelling startup or commit
leaves the connection unusable; storage providers must honor their existing
cancellation/cleanup contract. Commit or rollback failure also makes the session
unusable. A rollback failure preserves the original statement error and blocks
later execution. Storage IDs must be cloneable, Send and Sync, and transactions
must be Send and Sync so execution can retain metadata across asynchronous calls.

End-to-end tests in `in-memory-storage/tests/sql_execution.rs` exercise the public
client/connection/transaction path against real storage, including persistence,
rollback, schema changes, parameters, NULLs, types, arithmetic, ordering, and
provider constraint failures. Injected-failure tests in the local engine cover
cancellation, scan errors, failed commits, and failed rollback cleanup.
