# schengen-duckdb

DuckDB extension that exposes `schengen` core TPCH generators as DuckDB tables.

No storage/materialization formats. Data is generated on demand inside DuckDB fully in-memory

## What It Provides

The extension registers two entry points:

- `CALL schengen(scale_factor)`
- `schengen_scan(table_name, scale_factor)`

`CALL schengen(scale_factor)` creates or replaces session-local `TEMP VIEW`s for the standard TPCH tables:

- `region`
- `nation`
- `supplier`
- `part`
- `partsupp`
- `customer`
- `orders`
- `lineitem`

`schengen_scan(table_name, scale_factor)` is the lower-level table function that streams one generated table directly from `schengen` core.

## Build

From the repository root:

```sh
make release
```

or, if the build directory is already configured:

```sh
cmake --build build/release -j12
```

## Load

Example from the local DuckDB shell:

```sql
LOAD 'build/release/extension/schengen/schengen.duckdb_extension';
```

## Use Cases

### 1. Register all TPCH tables for the current session

```sql
CALL schengen(1.0);

SELECT count(*) FROM region;
SELECT count(*) FROM lineitem;
```

This is the main convenience path. After `CALL schengen(...)`, normal TPCH-style queries can reference `region`, `orders`, `lineitem`, and the rest as regular relations.

### 2. Scan one generated table directly

```sql
SELECT *
FROM schengen_scan('orders', 1.0)
LIMIT 10;
```

Useful when you do not want to register all views, or when you want to compare multiple scale factors side by side.

### 3. Reconfigure the session to another scale factor

```sql
CALL schengen(1.0);
SELECT count(*) FROM lineitem;

CALL schengen(2.0);
SELECT count(*) FROM lineitem;
```

`CALL schengen(...)` replaces the session `TEMP VIEW`s, so the new scale factor becomes active immediately for subsequent queries in that connection.

### 4. Run TPCH-like queries without intermediate files on disk

```sql
CALL schengen(1.0);

SELECT
    l_returnflag,
    l_linestatus,
    sum(l_quantity) AS sum_qty,
    sum(l_extendedprice) AS sum_base_price
FROM lineitem
GROUP BY 1, 2
ORDER BY 1, 2;
```

This is the main reason for the extension: run queries against generated TPCH data directly inside DuckDB, without first writing Parquet, ORC, Lance, or Vortex files.

## API Notes

- current implementation is correctness-first:
  - no filter pushdown
  - no projection pushdown
  - no parallel partition scan yet
