# DuckLake layout measurements

The selective read returned the same row count, sum of IDs and payload length in every arm. With a cold worker, partitioning by eight cohorts reduced the bytes fetched from 18.30 MB to 2.68 MB. Sorting by ID alone reduced them to 4.47 MB. The broad scan fetched about 21.4 MB with each of those layouts. Splitting into 256 shards reduced selective bytes again, but left 512 small files after the append. Its broad scan made 512 GETs and compaction timed out.

The initial build wrote 524,288 records. An incremental append added 65,536. IDs follow a fixed permutation, each payload is an MD5 string, and the selective query restricted one cohort and a range of 500 IDs. Both queries checked their answers against a separate calculation from the input sequence. Each layout had one build, one append, one compaction attempt, three reads per query without a restart and three per query with a fresh worker. The read order alternated across repetitions.

## Writes and maintenance

Times are caller seconds. File sizes are decimal kB after compaction or its terminal timeout. The local meter reports micro-US dollars for build, append and compaction. The fixture incurred no cloud charge.

| Layout | Build / append / compact (s) | Files after each | Append PUTs | Final file size (kB), min–max | Local meter, build / append / compact (µUSD) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 9.59 / 10.58 / 2.89 | 1 / 2 / 1 | 1 | 26,170.2–26,170.2 | 11 / 8 / 12 |
| Partition by cohort (8) | 9.12 / 10.01 / 2.89 | 8 / 16 / 8 | 8 | 3,258.7–3,262.9 | 12 / 9 / 17 |
| Sort by id | 15.25 / 10.56 / 2.86 | 1 / 2 / 1 | 1 | 26,133.0–26,133.0 | 17 / 9 / 13 |
| Cohort + id | 11.94 / 15.77 / 2.28 | 8 / 16 / 8 | 8 | 3,255.6–3,256.6 | 16 / 11 / 15 |
| Partition by shard (256) + id | 9.62 / 21.61 / 180.73 (timeout) | 256 / 512 / 512 | 256 | 11.6–83.8 | 30 / 119 / 5021 |

## Cold reads

Each entry shows the median of three repetitions. GET bytes count response bodies at the local object-store proxy. Warm repetitions, individual times, HTTP request counts and local meter events are in the [measurement data](duckfleet-layout-2026-11-29.json).

| Layout | Selective MB / GETs | Broad MB / GETs | Selective / broad caller s | Selective / broad meter (µUSD) |
| --- | ---: | ---: | ---: | ---: |
| Default | 18.30 / 15 | 21.47 / 15 | 8.38 / 10.70 | 53 / 58 |
| Partition by cohort (8) | 2.68 / 3 | 21.43 / 24 | 5.68 / 7.41 | 16 / 52 |
| Sort by id | 4.47 / 4 | 21.43 / 15 | 11.40 / 8.33 | 26 / 49 |
| Cohort + id | 2.67 / 3 | 21.40 / 24 | 9.29 / 3.86 | 11 / 10 |
| Partition by shard (256) + id | 1.34 / 16 | 24.39 / 512 | 2.80 / 6.26 | 4 / 53 |

The 256-shard append made 256 PUTs compared with one for the default. Its failed compaction consumed 5,021 µUSD on the local rate card and left all 512 files active. Eight cohorts achieved most of the selective-read byte savings and compacted to eight files. Adding a sort within each cohort changed selective bytes by less than 1% for this predicate. The host also ran other builds and slept during some repetitions. Compare file counts and transferred bytes directly. Caller timings and local meter values vary with host load and do not establish a cloud break-even point.

## Reproduce the comparison

Set the endpoint and token for a disposable DuckFleet Compose project. The benchmark creates a unique schema and restarts the named project’s small worker before each cold read. Run it with the DuckFleet adapter and CLI on PATH.

```sh
python3 scripts/duckfleet/layout_benchmark.py --compose-project "$COMPOSE_PROJECT_NAME" \
  --cold-reads --output layout-results.json
```
