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
Limit  (cost=17373.97..17374.10 rows=50 width=51) (actual time=79.270..79.274 rows=50 loops=1)
  Buffers: shared hit=3087, temp read=431 written=432
  ->  Sort  (cost=17373.97..17382.75 rows=3510 width=51) (actual time=79.269..79.272 rows=50 loops=1)
        Sort Key: (count(*)) DESC
        Sort Method: top-N heapsort  Memory: 33kB
        Buffers: shared hit=3087, temp read=431 written=432
        ->  GroupAggregate  (cost=15593.83..17257.37 rows=3510 width=51) (actual time=51.251..79.178 rows=709 loops=1)
              Group Key: t.test_label, f.priority_code
              Buffers: shared hit=3087, temp read=431 written=432
              ->  Sort  (cost=15593.83..15860.85 rows=106808 width=23) (actual time=51.194..57.359 rows=106735 loops=1)
                    Sort Key: t.test_label, f.priority_code
                    Sort Method: external merge  Disk: 3448kB
                    Buffers: shared hit=3087, temp read=431 written=432
                    ->  Hash Join  (cost=51.49..4481.87 rows=106808 width=23) (actual time=0.291..24.989 rows=106735 loops=1)
                          Hash Cond: (f.test_key = t.test_key)
                          Buffers: shared hit=3087
                          ->  Seq Scan on fct_lab_event f  (cost=0.00..4149.27 rows=106808 width=14) (actual time=0.005..15.800 rows=106735 loops=1)
                                Filter: (tat_minutes IS NOT NULL)
                                Rows Removed by Filter: 992
                                Buffers: shared hit=3072
                          ->  Hash  (cost=31.22..31.22 rows=1622 width=17) (actual time=0.279..0.279 rows=1622 loops=1)
                                Buckets: 2048  Batches: 1  Memory Usage: 97kB
                                Buffers: shared hit=15
                                ->  Seq Scan on dim_test t  (cost=0.00..31.22 rows=1622 width=17) (actual time=0.010..0.171 rows=1622 loops=1)
                                      Buffers: shared hit=15
Planning:
  Buffers: shared hit=158 read=1
Planning Time: 0.788 ms
Execution Time: 79.486 ms
```

## After covering index

```sql
CREATE INDEX IF NOT EXISTS fct_lab_event_tat_cover_idx
    ON warehouse.fct_lab_event (priority_code, test_key)
    INCLUDE (tat_minutes)
    WHERE tat_minutes IS NOT NULL
```

```
Limit  (cost=17137.64..17137.76 rows=50 width=51) (actual time=63.077..63.082 rows=50 loops=1)
  Buffers: shared hit=16 read=528, temp read=431 written=432
  ->  Sort  (cost=17137.64..17146.41 rows=3510 width=51) (actual time=63.077..63.079 rows=50 loops=1)
        Sort Key: (count(*)) DESC
        Sort Method: top-N heapsort  Memory: 33kB
        Buffers: shared hit=16 read=528, temp read=431 written=432
        ->  GroupAggregate  (cost=15359.05..17021.04 rows=3510 width=51) (actual time=35.829..63.001 rows=709 loops=1)
              Group Key: t.test_label, f.priority_code
              Buffers: shared hit=16 read=528, temp read=431 written=432
              ->  Sort  (cost=15359.05..15625.81 rows=106704 width=23) (actual time=35.778..41.414 rows=106735 loops=1)
                    Sort Key: t.test_label, f.priority_code
                    Sort Method: external merge  Disk: 3448kB
                    Buffers: shared hit=16 read=528, temp read=431 written=432
                    ->  Hash Join  (cost=51.91..4256.53 rows=106704 width=23) (actual time=0.240..15.433 rows=106735 loops=1)
                          Hash Cond: (f.test_key = t.test_key)
                          Buffers: shared hit=16 read=528
                          ->  Index Only Scan using fct_lab_event_tat_cover_idx on fct_lab_event f  (cost=0.42..3924.21 rows=106704 width=14) (actual time=0.061..8.257 rows=106735 loops=1)
                                Heap Fetches: 0
                                Buffers: shared hit=1 read=528
                          ->  Hash  (cost=31.22..31.22 rows=1622 width=17) (actual time=0.174..0.174 rows=1622 loops=1)
                                Buckets: 2048  Batches: 1  Memory Usage: 97kB
                                Buffers: shared hit=15
                                ->  Seq Scan on dim_test t  (cost=0.00..31.22 rows=1622 width=17) (actual time=0.003..0.081 rows=1622 loops=1)
                                      Buffers: shared hit=15
Planning:
  Buffers: shared hit=47 read=1
Planning Time: 0.264 ms
Execution Time: 63.264 ms
```
