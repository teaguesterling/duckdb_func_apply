# Run a function chosen by a column, with an allowlist

Use this when each row names the rule to apply and you must not let data call any function it likes.

## Install

```sql
INSTALL func_apply FROM community;
LOAD func_apply;
```

## Make the input

```bash
printf 'kind,value\nemail,  A@X.ORG \nname, bo \nnote,  keep \n' > rows.csv
```

## Query

```sql
CREATE MACRO clean_email(x) AS lower(trim(x));
CREATE MACRO clean_name(x) AS upper(trim(x));

SELECT kind,
       func_dispatch(MAP{'email': 'clean_email', 'name': 'clean_name', '*': 'trim'},
                     kind, value) AS cleaned
FROM read_csv('rows.csv');
```

When the column holds the function name itself, restrict `apply` with an allowlist:

```sql
SELECT func_apply_set_security_mode('whitelist') AS a;
SELECT func_apply_set_whitelist(['upper', 'lower']) AS b;
SELECT func_apply_set_on_block('null') AS c;
SELECT func_apply_lock_security() AS d;

SELECT f, apply(f, 'Abc') AS result
FROM (VALUES ('upper'), ('lower'), ('getenv')) t(f);
```

## Output

```text
┌───────┬─────────┐
│ kind  │ cleaned │
├───────┼─────────┤
│ email │ a@x.org │
│ name  │ BO      │
│ note  │ keep    │
└───────┴─────────┘
┌─────────────────────────────────┐
│                a                │
├─────────────────────────────────┤
│ Security mode set to: whitelist │
└─────────────────────────────────┘
┌────────────────────────────────┐
│               b                │
├────────────────────────────────┤
│ Whitelist set with 2 functions │
└────────────────────────────────┘
┌────────────────────────────────┐
│               c                │
├────────────────────────────────┤
│ On-block behavior set to: null │
└────────────────────────────────┘
┌───────────────────────────────────────────────┐
│                       d                       │
├───────────────────────────────────────────────┤
│ Security settings locked (cannot be unlocked) │
└───────────────────────────────────────────────┘
┌────────┬────────┐
│   f    │ result │
├────────┼────────┤
│ upper  │ ABC    │
│ lower  │ abc    │
│ getenv │ NULL   │
└────────┴────────┘
```

## Notes and limits

- A route map is itself an allowlist: a key that is not in the map goes to `'*'`.
- With `on_block` set to `'error'`, a blocked call stops the query instead of giving `NULL`.
- The allowlist applies to `apply`, `func_dispatch` and `apply_table`. With `'null'`, a blocked `apply` or `func_dispatch` route gives `NULL`. A blocked `apply_table` stops the query with a Binder Error, whatever `on_block` says.
- `func_apply_lock_security()` cannot be undone in that session. Call it after you set the rules.
- Lock before you run SQL that another person or an agent wrote. Without the lock, that SQL can change the rules.

Combines with: a table of rules that holds the key and the function name.

Tested on DuckDB 2.0.1, func_apply 0.4.0.
