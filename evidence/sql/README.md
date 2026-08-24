# SQL optimisation evidence

Query (dashboard TAT percentiles by test and priority):

```sql
SELECT
    t.test_label,
    f.priority_code,
    percentile_cont(0.50) WITHIN GROUP (ORDER BY f.tat_minutes) AS p50_tat_minutes,
    percentile_cont(0.90) WITHIN GROUP (ORDER BY f.tat_minutes) AS p90_tat_minutes,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY f.tat_minutes) AS p95_tat_minutes,
    count(*) AS result_count
FROM warehouse.fct_lab_event f
JOIN warehouse.dim_test t ON t.test_key = f.test_key
WHERE f.tat_minutes IS NOT NULL
GROUP BY t.test_label, f.priority_code
ORDER BY result_count DESC
LIMIT 50
```

## Before covering index

```
Limit  (cost=17361.84..17361.96 rows=50 width=51) (actual time=382.123..382.138 rows=50 loops=1)
  Buffers: shared hit=32 read=3055 written=1570, temp read=431 written=432
  ->  Sort  (cost=17361.84..17370.61 rows=3510 width=51) (actual time=382.121..382.130 rows=50 loops=1)
        Sort Key: (count(*)) DESC
        Sort Method: top-N heapsort  Memory: 33kB
        Buffers: shared hit=32 read=3055 written=1570, temp read=431 written=432
        ->  GroupAggregate  (cost=15583.37..17245.24 rows=3510 width=51) (actual time=301.698..381.770 rows=709 loops=1)
              Group Key: t.test_label, f.priority_code
              Buffers: shared hit=32 read=3055 written=1570, temp read=431 written=432
              ->  Sort  (cost=15583.37..15850.11 rows=106696 width=23) (actual time=301.466..319.203 rows=106735 loops=1)
                    Sort Key: t.test_label, f.priority_code
                    Sort Method: external merge  Disk: 3448kB
                    Buffers: shared hit=32 read=3055 written=1570, temp read=431 written=432
                    ->  Hash Join  (cost=51.49..4481.58 rows=106696 width=23) (actual time=0.904..207.220 rows=106735 loops=1)
                          Hash Cond: (f.test_key = t.test_key)
                          Buffers: shared hit=32 read=3055 written=1570
                          ->  Seq Scan on fct_lab_event f  (cost=0.00..4149.27 rows=106696 width=14) (actual time=0.032..174.653 rows=106735 loops=1)
                                Filter: (tat_minutes IS NOT NULL)
                                Rows Removed by Filter: 992
                                Buffers: shared hit=32 read=3040 written=1570
                          ->  Hash  (cost=31.22..31.22 rows=1622 width=17) (actual time=0.854..0.855 rows=1622 loops=1)
                                Buckets: 2048  Batches: 1  Memory Usage: 97kB
                                Buffers: shared read=15
                                ->  Seq Scan on dim_test t  (cost=0.00..31.22 rows=1622 width=17) (actual time=0.049..0.547 rows=1622 loops=1)
                                      Buffers: shared read=15
Planning:
  Buffers: shared hit=141 read=19 dirtied=1
Planning Time: 2.229 ms
Execution Time: 382.828 ms
```

## After covering index

```sql
CREATE INDEX IF NOT EXISTS fct_lab_event_tat_cover_idx
    ON warehouse.fct_lab_event (priority_code, test_key)
    INCLUDE (tat_minutes)
    WHERE tat_minutes IS NOT NULL
```

```
Limit  (cost=17134.71..17134.83 rows=50 width=51) (actual time=234.372..234.388 rows=50 loops=1)
  Buffers: shared hit=16 read=528, temp read=431 written=432
  ->  Sort  (cost=17134.71..17143.48 rows=3510 width=51) (actual time=234.369..234.380 rows=50 loops=1)
        Sort Key: (count(*)) DESC
        Sort Method: top-N heapsort  Memory: 33kB
        Buffers: shared hit=16 read=528, temp read=431 written=432
        ->  GroupAggregate  (cost=15356.45..17018.11 rows=3510 width=51) (actual time=138.414..233.917 rows=709 loops=1)
              Group Key: t.test_label, f.priority_code
              Buffers: shared hit=16 read=528, temp read=431 written=432
              ->  Sort  (cost=15356.45..15623.16 rows=106682 width=23) (actual time=138.275..158.547 rows=106735 loops=1)
                    Sort Key: t.test_label, f.priority_code
                    Sort Method: external merge  Disk: 3448kB
                    Buffers: shared hit=16 read=528, temp read=431 written=432
                    ->  Hash Join  (cost=51.91..4255.93 rows=106682 width=23) (actual time=0.732..60.695 rows=106735 loops=1)
                          Hash Cond: (f.test_key = t.test_key)
                          Buffers: shared hit=16 read=528
                          ->  Index Only Scan using fct_lab_event_tat_cover_idx on fct_lab_event f  (cost=0.42..3923.66 rows=106682 width=14) (actual time=0.101..34.450 rows=106735 loops=1)
                                Heap Fetches: 0
                                Buffers: shared hit=1 read=528
                          ->  Hash  (cost=31.22..31.22 rows=1622 width=17) (actual time=0.613..0.614 rows=1622 loops=1)
                                Buckets: 2048  Batches: 1  Memory Usage: 97kB
                                Buffers: shared hit=15
                                ->  Seq Scan on dim_test t  (cost=0.00..31.22 rows=1622 width=17) (actual time=0.009..0.258 rows=1622 loops=1)
                                      Buffers: shared hit=15
Planning:
  Buffers: shared hit=44 read=1
Planning Time: 0.944 ms
Execution Time: 235.057 ms
```
