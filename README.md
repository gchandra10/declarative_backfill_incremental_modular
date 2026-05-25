# Modular Backfill + Incremental CDC Pipeline

This project demonstrates a clean modular approach for:

- Historical backfill
- Incremental CDC processing
- Auto CDC merge into final target

**Core idea: Backfill once then switch to Incremental CDC forever**

> resources/poc3_backfill_incremental_modular.pipeline.yml

----

Open sql/load_data.sql in batches.

----

## BACKFILL

### Mode

```
pipeline.run_mode = BACKFILL
```

### Date Range

```
pipeline.backfill_start_date = 2026-05-01
pipeline.backfill_end_date   = 2026-05-31
```

### Single Load

```
pipeline.backfill_mode = ALL
```

**Good for:**

- Small datasets
- Quick demos

**Avoid for:**

- Multi-year historical loads

### Chunked Load

Load historical data in chunks.

Example: 7-day chunks

```
pipeline.backfill_mode = N
pipeline.backfill_chunk_days = 7
```

| Data Size | Suggested Chunk |
| --------- | --------------- |
| Small     | 30 days         |
| Medium    | 7-14 days       |
| Large     | 1-7 days        |


## INCREMENTAL

**Start incremental first time.**

```
pipeline.run_mode = INCREMENTAL
pipeline.orders_cdf_start_version   = 1
pipeline.payments_cdf_start_version = 1
```

**Second or subsequent Incremental Loads**

```
pipeline.run_mode = INCREMENTAL
pipeline.orders_cdf_start_version   = ""
pipeline.payments_cdf_start_version = ""
```

## Recommended Execution Order

Run historical backfill.

```
pipeline.run_mode = BACKFILL
```

Run incremental first time with starting versions.

```
pipeline.run_mode = INCREMENTAL

pipeline.orders_cdf_start_version   = 1
pipeline.payments_cdf_start_version = 1
```

Run normal incremental processing.

```
pipeline.run_mode = INCREMENTAL

pipeline.orders_cdf_start_version   = ""
pipeline.payments_cdf_start_version = ""
```


## Common Bad Patterns

- Setting the version each time, as after first iteration it reads from Checkpoint.

```
pipeline.orders_cdf_start_version = 1
```

- For multi-year data

```
pipeline.backfill_mode = ALL
```

