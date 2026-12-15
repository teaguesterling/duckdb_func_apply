# DuckDB FuncApply Extension

Dynamic function application for DuckDB - call functions by name at runtime.

## Overview

The FuncApply extension provides dynamic function invocation capabilities for DuckDB, allowing you to:

- Call any scalar function or macro by name using `apply()`
- Pass arguments dynamically using `apply_with()`
- Call table functions dynamically using `apply_table()` and `apply_table_with()`
- Check if functions exist with `function_exists()`
- Route a value to one of several functions with `func_dispatch()`

This is useful for data-driven transformations, dynamic SQL generation, and building flexible data pipelines.

## Quick Start

```sql
-- Load the extension
LOAD func_apply;

-- Call scalar functions dynamically
SELECT apply('upper', 'hello world');
-- Result: HELLO WORLD

SELECT apply('substr', 'hello world', 7, 5);
-- Result: world

-- Call table functions dynamically
SELECT * FROM apply_table('range', 5);
-- Returns: 0, 1, 2, 3, 4

SELECT * FROM apply_table('generate_series', 1, 10, 2);
-- Returns: 1, 3, 5, 7, 9

-- Check if a function exists before calling
SELECT function_exists('my_custom_func');
-- Result: true/false
```

## Recipes

Short, tested tasks with their input and output:

- [Call a table function by name, with named parameters](docs/recipes/call-a-table-function-by-name.md)
- [Run a function chosen by a column, with an allowlist](docs/recipes/choose-a-function-by-column.md)

## Functions

### `apply(func_name, ...args)`

Calls a function by name with the provided arguments.

```sql
-- String functions
SELECT apply('upper', 'hello');           -- HELLO
SELECT apply('concat', 'a', 'b', 'c');    -- abc
SELECT apply('substr', 'hello', 2, 3);    -- ell

-- Numeric functions
SELECT apply('abs', -42);                 -- 42
SELECT apply('round', 3.14159, 2);        -- 3.14

-- List functions (macros)
SELECT apply('list_sum', [1, 2, 3, 4]);   -- 10
SELECT apply('list_reverse', [1, 2, 3]); -- [3, 2, 1]

-- Named arguments are ACCEPTED, but forwarding is purely positional: the
-- alias names are ignored, and args are matched by position alone. This
-- example "works" only because start:=7, length:=5 happens to match
-- substr's declared positional order (string, start, length):
SELECT apply('substr', 'hello world', start := 7, length := 5);  -- world
-- Reorder the aliases and the result reorders too, proving it:
SELECT apply('substr', 'hello world', length := 5, start := 7);  -- o world
```

### `apply_with(func_name, args, kwargs)`

Calls a function with arguments provided as a list.

```sql
-- Basic usage
SELECT apply_with('upper', args := ['hello']);
-- Result: HELLO

-- With positional syntax
SELECT apply_with('concat', ['a', 'b', 'c'], NULL);
-- Result: abc
```

**Note:** DuckDB lists must be homogeneous (same type). For mixed-type arguments, use `apply()` directly.

**`kwargs` is not yet implemented for `apply_with`.** The parameter is accepted
for forward compatibility, but passing a non-empty struct raises
`kwargs (named parameters) are not yet supported`. Use `apply()` with named
arguments (`apply('substr', s, start := 7, length := 5)`) for scalar named
parameters. (`apply_table_with` *does* support `kwargs` — see below.)

### `func_dispatch(routes, key, ...args)`

Dispatches to the function named by `routes[key]`, forwarding `...args`.

```sql
LOAD urlpattern;

CREATE MACRO get_git_object_path(p) AS regexp_replace(p, '^git://', 'GIT:');
CREATE MACRO get_http_path(p) AS regexp_replace(p, '^https?://', 'HTTP:');

SELECT func_dispatch(MAP{'git': 'get_git_object_path', 'https': 'get_http_path'},
                      urlpattern_protocol(filename),
                      filename) AS cleaned
FROM (VALUES ('git://host/a/b.git')) t(filename);
-- Result: GIT:host/a/b.git
```

You can wrap it in a convenience macro that forwards the wrapping macro's own
parameter:

```sql
CREATE MACRO normalize_name(filename) AS
  func_dispatch(MAP{'git': 'get_git_object_path', 'https': 'get_http_path'},
                'git',
                filename);

SELECT normalize_name('git://host/a/b.git');
-- Result: GIT:host/a/b.git
```

A macro's body is validated when the macro is *created*, and at that point
`filename` has no concrete type yet. `func_dispatch` detects that the forwarded
argument types are unknown and skips its per-candidate bind check entirely,
falling back to `VARCHAR` — it cannot judge whether a route accepts an argument
it knows nothing about. Call sites that forward concrete types still get the
full check and the real return type.

Unlike `apply()` with a dynamic name, `func_dispatch` binds every function in
the routing map at plan time, so the result keeps its **real type**:

```sql
CREATE MACRO pair(x) AS [x, x];

-- apply() with a dynamic name returns the STRING '[7, 7]':
SELECT typeof(apply(MAP{'a':'pair'}[k], 7)) FROM (VALUES ('a')) t(k);  -- VARCHAR

-- func_dispatch returns a real list:
SELECT typeof(func_dispatch(MAP{'a':'pair'}, 'a', 7));                 -- INTEGER[]
```

| behavior | result |
|----------|--------|
| `key` missing from `routes` | `NULL` |
| `key` is `NULL` | `NULL` |
| `routes` contains a `'*'` entry | used when `key` is missing |
| candidates return different types | unified where an implicit cast exists (`INTEGER`+`BIGINT` -> `BIGINT`); a bind error otherwise, which includes `INTEGER`+`VARCHAR` — true even if one candidate's body is a bare literal |
| a candidate can't be bound against the forwarded arguments (e.g. wrong arity) | a bind error for the **whole call**, no matter what the other candidates agree on — every route in a constant routing map must accept the forwarded arguments |
| a forwarded argument has no concrete type yet (a macro body's own parameter, a prepared-statement `?`, a bare `NULL`) | no candidate is judged; the return type falls back to `VARCHAR` |
| a candidate is callable but its return type can't be determined (its body folds to `NULL`) | the return type falls back to `VARCHAR`; not an error |
| `routes` is not a constant | works, but the return type falls back to `VARCHAR` |

**Watch the key extractor.** The map key must match exactly what the extractor
produces. For a URL these differ:

| expression | value for `git://host/x` |
|------------|--------------------------|
| `urlpattern_protocol(p)` | `git` |
| `url_parse(p).protocol` | `git:` |

A key of `'git://'` matches neither and silently returns `NULL`.

The routing map is checked against the session [security policy](#security-model)
at run time, including the `'*'` entry.

### `apply_table(func_name, ...args)`

Calls a table function by name and returns its results as a table.

```sql
-- Basic range
SELECT * FROM apply_table('range', 5);
-- Returns: 0, 1, 2, 3, 4

-- Generate series with step
SELECT * FROM apply_table('generate_series', 1, 10, 2);
-- Returns: 1, 3, 5, 7, 9

-- Use in joins
SELECT d.*, r.range as idx
FROM my_data d
CROSS JOIN apply_table('range', 3) r;

-- Use in subqueries
SELECT * FROM my_table
WHERE id IN (SELECT range FROM apply_table('range', 100));
```

### `apply_table_with(func_name, args, kwargs)`

Calls a table function with arguments provided as a list and optional named parameters.

```sql
-- Basic usage
SELECT * FROM apply_table_with('range', args := [5]);
-- Returns: 0, 1, 2, 3, 4

-- Positional arguments go in `args`, in order
SELECT * FROM apply_table_with('generate_series', args := [1, 10, 2]);
-- Returns: 1, 3, 5, 7, 9

-- `kwargs` is for the target function's NAMED parameters
SELECT * FROM apply_table_with('repeat_row', args := [42], kwargs := {num_rows: 3});
-- Returns: 42, 42, 42
```

**`kwargs` is not a second way to pass positional arguments.** Each key must be
a named parameter the target table function actually declares, or the bind
fails (`Invalid named parameter "step" for function generate_series`). Check
`duckdb_functions()` if you are unsure which parameters a function names.

### `function_exists(name)`

Returns true if a function with the given name exists.

```sql
SELECT function_exists('upper');           -- true
SELECT function_exists('nonexistent');     -- false

-- Use for conditional logic
SELECT CASE
    WHEN function_exists(func_name) THEN apply(func_name, value)
    ELSE 'N/A'
END
FROM my_table;
```

## Supported Function Types

| Type | Supported | Functions to Use | Example |
|------|-----------|------------------|---------|
| Scalar functions | Yes | `apply`, `apply_with` | `upper`, `abs`, `substr` |
| Macros | Yes | `apply`, `apply_with` | `list_sum`, `list_reverse` |
| Table functions | Yes | `apply_table`, `apply_table_with` | `range`, `generate_series` |
| Aggregate functions | No | N/A | `sum`, `avg` |

## Return Types

For a **constant** function name, the bind step looks up the target function and
gives the result column its real type (e.g. `apply('abs', -3)` is `INTEGER`).

For a **dynamic** function name (a column or expression that can't be resolved
at bind time), the result type cannot be known ahead of execution, so the
column is typed `VARCHAR` and non-string results are stringified. Cast the
result if you need a specific type:

```sql
-- func_name comes from a column -> result is VARCHAR
SELECT apply(t.func_name, t.value)::INTEGER FROM t;
```

`VARCHAR` is also the fallback whenever the bind-time lookup cannot complete for
a constant name — an unrecognised name, or one whose arguments do not resolve to
an overload at bind time. `typeof()` will tell you which type you actually got.

## Security Model

`apply` and `apply_table` run on the **caller's own context** — they add no
privilege beyond the SQL the caller could already execute directly. They are a
dynamic-dispatch convenience, **not a sandbox**.

For scenarios that embed func_apply and want to restrict which functions can be
invoked (e.g. a function name derived from less-trusted input), an optional,
opt-in policy is available. It is **per session** and defaults to `none`:

| Function | Description |
|----------|-------------|
| `func_apply_set_security_mode(mode)` | `'none'`, `'blacklist'`, `'whitelist'`, or `'validator'` |
| `func_apply_set_whitelist([...])` / `func_apply_set_blacklist([...])` | Set allowed / denied function names |
| `func_apply_set_validator(func_name)` | Name of the function consulted in `'validator'` mode |
| `func_apply_set_on_block(behavior)` | What a blocked call does: `'error'` (default), `'null'`, or `'default'` |
| `func_apply_set_block_default(value)` | Value returned when `on_block = 'default'` |
| `func_apply_get_security_config()` | Read back the session's current policy |
| `func_apply_lock_security()` | Irreversibly lock the current session's policy |

`'blacklist'` mode starts from a built-in deny list (`load`, `install`,
`uninstall`, `force_install`, `system`, `getenv`, `export_database`,
`import_database`, `create_secret`, `drop_secret`), which
`func_apply_set_blacklist` replaces wholesale. That list is inert under the
default `mode = 'none'`.

```sql
-- Only allow 'range' to be invoked dynamically in this session
SELECT func_apply_set_security_mode('whitelist');
SELECT func_apply_set_whitelist(['range']);
SELECT func_apply_lock_security();  -- prevent further changes this session
```

The policy lives on the session's `ClientContext` and does not leak across
connections. Versions before **0.2.0** stored it process-globally and could be
bypassed via identifier injection in `apply_table_with` — see security advisory
[GHSA-55g5-vp25-phpg](https://github.com/teaguesterling/duckdb_func_apply/security/advisories/GHSA-55g5-vp25-phpg);
upgrade to 0.2.0+.

## Use Cases

### Data-Driven Transformations

```sql
-- Store transformation rules in a table
CREATE TABLE transforms (
    column_name VARCHAR,
    func_name VARCHAR
);

INSERT INTO transforms VALUES
    ('name', 'upper'),
    ('email', 'lower'),
    ('phone', 'trim');

-- Apply transformations dynamically
SELECT apply(t.func_name, d.value) as result
FROM data d
JOIN transforms t ON d.column = t.column_name;
```

### Dynamic Function Selection

```sql
-- Choose function based on data type
SELECT apply(
    CASE typeof(value)
        WHEN 'VARCHAR' THEN 'upper'
        WHEN 'INTEGER' THEN 'abs'
        ELSE 'to_string'
    END,
    value
) FROM my_table;
```

### Validation Before Execution

```sql
-- Only call functions that exist
SELECT
    func_name,
    CASE WHEN function_exists(func_name)
         THEN apply(func_name, 'test')
         ELSE 'Function not found'
    END as result
FROM function_list;
```

### Dynamic Table Generation

```sql
-- Generate dynamic row counts based on configuration
SELECT * FROM apply_table('range', row_count)
WHERE row_count = (SELECT max_rows FROM config);

-- Use table functions in cross joins for data expansion
SELECT d.*, idx.range as position
FROM my_data d
CROSS JOIN apply_table('range', d.repeat_count) idx;
```

## Building

### Prerequisites

DuckDB extensions use VCPKG for dependency management:

```shell
git clone https://github.com/Microsoft/vcpkg.git
./vcpkg/bootstrap-vcpkg.sh
export VCPKG_TOOLCHAIN_PATH=`pwd`/vcpkg/scripts/buildsystems/vcpkg.cmake
```

### Build

```sh
make
```

### Test

```sh
make test
```

## Installation

### From Source

After building, the extension is available at:
```
./build/release/extension/func_apply/func_apply.duckdb_extension
```

Load it in DuckDB:
```sql
LOAD 'path/to/func_apply.duckdb_extension';
```

### Unsigned Extensions

To load unsigned extensions, start DuckDB with:

```shell
duckdb -unsigned
```

Or in Python:
```python
con = duckdb.connect(':memory:', config={'allow_unsigned_extensions': 'true'})
```

## Documentation

See the [docs/](docs/) folder for detailed documentation:

- [API Reference](docs/api.md) - Complete function reference
- [Examples](docs/examples.md) - Usage examples and patterns
- [Internals](docs/internals.md) - Implementation details

## License

MIT License - see LICENSE file for details.
