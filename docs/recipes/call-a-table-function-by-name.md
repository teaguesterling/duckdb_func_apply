# Call a table function by name, with named parameters

Use this when the function name and its options are data, for example a list of files and the reader for each one.

## Install

```sql
INSTALL func_apply FROM community;
LOAD func_apply;
```

## Make the input

```bash
printf 'id;name\n1;ana\n2;ben\n' > people.txt
```

## Query

```sql
SELECT * FROM apply_table_with('read_csv',
                               args := ['people.txt'],
                               kwargs := {delim: ';', header: true});
```

## Output

```text
┌────┬──────┐
│ id │ name │
├────┼──────┤
│ 1  │ ana  │
│ 2  │ ben  │
└────┴──────┘
```

## Notes and limits

- Use `apply_table_with` for named parameters. `apply_table` rejects them: `Invalid named parameter "delim" for function apply_table`.
- The function name and arguments must be constants. A column, also through `LATERAL`, is a bind error: `does not support lateral join column parameters`.
- `args` is a list, so its elements share one type.
- `kwargs` reaches only the named parameters of the target. `generate_series` has none, so pass its values in `args`.
- To choose a scalar function per row, see [Run a function chosen by a column](choose-a-function-by-column.md).

Combines with: any table function, also one from another extension.

Tested on DuckDB 2.0.1, func_apply 0.4.0.
