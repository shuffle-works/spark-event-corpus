# spark-event-corpus

Generates real Spark event logs by running real Spark jobs in Docker, not by
synthesizing JSON, across Spark versions, table formats, and a bounded
scenario matrix. It also sources additional real logs from public
repositories. The result is a corpus for testing
[sparkforensics](https://github.com/shuffle-works/sparkforensics) against
workloads whose bottlenecks are known in advance.

The generator lives here; the logs themselves live in a sibling data repo (see
below). `index.json` is the catalog tying the two together: one entry per log,
recording its id, path, checksum, source, and, for generated logs, the config
that produced it, the detector tags it makes fire (`targets_detectors`), the
tags it was designed for but does not reach, each with the measured reason
(`known_misses`), the detector rules whose estimated saving it was designed
to make large but does not, each with the measured reason
(`known_saving_misses`), and the tags that actually fire on it
(`fires_detectors`, see [Check the detector tags](#check-the-detector-tags)).

## Prerequisites

- Docker (the workload runs on a throwaway Spark standalone cluster) and
  network access (Spark images and Maven artifacts).
- **A sibling `spark-event-corpus-data` git repo**, cloned next to this one:

      <parent>/
        spark-event-corpus/        # this repo: generator + catalog
        spark-event-corpus-data/   # the logs themselves

  The generation scripts write logs into `spark-event-corpus-data/logs/`. It
  has to be a real clone, not just a directory, because the corpus is
  committed and tagged there by hand once generation finishes, and every
  catalog entry's `data_repo_tag` refers to that tag.

All scripts under `scripts/` are meant to be run by hand, not in CI.

## Setup

    python3 -m venv .venv && source .venv/bin/activate
    pip install -r requirements.txt

## Run the tests

    pytest

Unit tests only (CI runs them on every push and pull request). They cover the
matrix, catalog, validation, the detector-tag check, and the compose/env
contract, and need neither Docker, Node, nor network.

## Generate the corpus

    python3 scripts/run_generation.py
    python3 scripts/fetch_external.py

**Both are safe to re-invoke.** Each skips ids already present in
`index.json` before doing any work, so a run interrupted by a container
failure, a flaky download, or a machine reboot can simply be started again and
picks up where it left off. A restart also keeps stamping the tag the earlier
invocation used rather than a fresh date-based one, so entries from a single
generation run stay on one tag even if it spans days.

`--tag` sets the data repo tag new entries are stamped with. Without it, new
entries reuse the tag the catalog's existing entries carry, which is right for
a restart but wrong when adding runs to a corpus whose logs are already
tagged: pass a fresh tag then, and pass the same one again on any restart. A
tag is a date with an optional suffix (`v2026-12-04`, `v2026-12-04-savings`).
`--only <run id>...` generates just those runs, so each Docker run can be
started on its own.

To regenerate some runs, delete their entries from `index.json` first; every
other run is skipped as already done. `--data-repo` writes the logs into a
different `spark-event-corpus-data` clone than the sibling one.

### Pinned Spark versions

`SPARK_VERSIONS` in `src/corpus/versions.py` pins one patch release per minor
line, and `SCENARIO_SPARK_LINE` picks the line the scenario runs use. Nothing
resolves versions from the network, so a run never changes because Apache
published or dropped a release. Baseline ids are keyed by minor line
(`spark-4.1-parquet-baseline`) and the patch is recorded in the entry's
`spark_version`: bumping a patch regenerates the same ids, so file names that
consumers hard-code keep working. Scenario ids (`pairwise-01`, `failure-job`)
do not carry a version; changing `SCENARIO_SPARK_LINE` means regenerating them
(delete their catalog entries first).

    python3 scripts/run_generation.py --check-upstream

prints where the pinned set differs from the Apache dist listing (newer patch,
unpinned minor, pinned patch missing from the listing) and generates nothing.

### Expect 43 generated runs, not 44

`run_generation.py` covers four Spark minor lines (3.5, 4.0, 4.1, 4.2) times
three table formats = 12 baselines, plus 7 pairwise scenario runs, 4 failure
scenario runs and 2 cache scenario runs on the scenario line (4.2) = 25, plus 5
event-log, 5 Delta DML and 8 savings scenario runs (see below), plus 1 showcase run = 44. One of
those, **Spark 4.2 + Iceberg, is deliberately skipped**: Iceberg has not
published a Spark 4.2 runtime artifact yet, so there is nothing to run
against. The script prints
`SKIPPED: ... no upstream table-format artifact available yet` and continues.
A 43-of-44 count is the expected outcome, not a failure. It becomes 44 on its
own once upstream Iceberg ships that artifact and `TABLE_FORMAT_ARTIFACTS` in
`src/corpus/table_formats.py` gains a `4.2` to `iceberg` entry.

## Check the detector tags

    python3 scripts/verify_detectors.py [--data-repo <path>]

Runs `sparkforensics-analyze <log> --format json` over every self-generated
log, writes the tags of the findings it reports into each entry's
`fires_detectors`, and stamps `fires_detectors_checked_with` with the exact CLI
it used. The CLI is pinned (`SPARKFORENSICS_CLI_VERSION` in
`src/corpus/detectors.py`) and fetched from npm through `npx`, so the only
extra prerequisite is Node. `--data-repo` defaults to the sibling
`spark-event-corpus-data` clone. Run it after generating, and again after
bumping the pinned version, then commit the updated `index.json`.

A tag counts as fired only when it appears in `findings`; tags listed under
`cleanChecks` ran and found nothing. External logs have no targets and are
skipped. Before analyzing, each log's checksum is compared with its catalog
entry, so the observed tags always describe the cataloged log. The analyzer
exits `3` ("inconclusive") on every log without an application-end event,
such as `failure-killed-run`, but still prints its full report, so that exit
counts as a successful analysis.

Exit codes: `0` every targeted tag fired, `1` at least one targeted tag did
not fire (each is printed as `MISSED`), `2` at least one log could not be
checked (missing, checksum mismatch, or analyzer failure). `index.json` is
rewritten either way.

Against sparkforensics-cli 0.2.4, 55 of the 57 targeted scenario and tag
pairs fire, so the script currently exits `1`. Every pairwise, failure,
showcase and savings target fires; the two misses are the cache runs, which target `CSTOR`
as rebuilt on `SparkListenerBlockUpdated` events, which 0.2.4 predates. A tag
listed under an entry's `known_misses` is not a target, so it never counts as
missed. `known_saving_misses` is keyed by detector rule name (such as
`underBroadcast`), not by tag, and the script does not read it.

## The scenario matrix

Beyond the per-version baselines, seven pairwise runs vary seven binary axes
(AQE, shuffle partitions, dynamic allocation, speculation, slow host, skew,
caching) over a Taguchi L8 orthogonal array: the minimal design in which every
pair of axis settings occurs at least once, so 7 runs cover what 128 would
exhaustively. Each row declares the detector tags it targets; see
`src/corpus/matrix.py`.

Two details are load-bearing and easy to undo by accident, so
`tests/test_compose_contract.py` pins them:

- **Broadcast joins are disabled**
  (`spark.sql.autoBroadcastJoinThreshold=-1`). The workload's dimension tables
  are small enough that Spark would otherwise broadcast every join, producing
  no shuffle at all, which in turn makes the shuffle-partitions axis inert and
  leaves the shuffle, spill, partitioning, and skew detectors with nothing to
  find.
- **Every worker advertises an explicit core count** (`--cores`), and the
  slow-host axis throttles worker-2's *CPU quota* instead: on a slow-host row
  it takes 6 task slots on 0.3 CPU. Left to auto-detect, the Worker JVM reads
  its core count off the container's cgroup quota, so a "slow" host would
  merely be handed fewer tasks while running each one at full speed, giving
  the host and straggler detectors no per-task slowdown to see.

### Scaled to clear the detector floors

The baseline workload is too small for most detector floors, so the pairwise
rows scale it up, each knob for the floor it clears (`PAIRWISE_SCALE` and the
rows in `src/corpus/matrix.py`):

| Knob | Rows | Clears |
|---|---|---|
| a third worker, `spark-worker-3`, 2 CPU and 2 slots | all | `HOST` needs 3 hosts or executors |
| worker-2 advertises 6 slots on 0.3 CPU | slow-host rows 01, 03, 04, 06 | `HOST` on short tasks; 6 speculated tail tasks for `SPEC` |
| `spark.default.parallelism=20` | all | `HOST` needs a stage of 15 or more tasks |
| 8 extra columns of `rand()` doubles | all but 01 | `SHFL`, `PART` |
| 10M rows; 16M on 03 and 07; 50M narrow rows on 01 | per row | `SHFL`, `PART`; on 01 the hot task outlasts the speculated tail |
| one hot key holding 80% of rows | skew rows 01, 02, 05, 06 | `PART`; `SPEC` on 01 |
| 4 join keys instead of 1000 | skew-free 2000-partition rows 03, 07 | `PART` without injected skew |
| workers sleep 45 s before starting | cold-start rows 02, 03, 04, 05 | `COLD` (first executor over 30 s after the first stage), `UTIL` |
| `spark.memory.fraction=0.02` | spill rows 04, 05, 06, 07 | `SPILL` |
| the fact table is written to Parquet, read back, and counted again after the join | caching rows 01, 02, 04, 07 | `CACHE` counts file-scan relations read by two or more SQL executions |
| `spark.eventLog.logBlockUpdates.enabled=true` | caching rows 01, 02, 04, 07 | gives `CSTOR` the cached partitions to measure |
| `spark.speculation.minTaskRuntime=12s` | speculation rows 01, 03, 05, 07 | `SPEC` needs its losers to add up to 60 s |

The baselines, failure and cache scenarios keep the unscaled two-worker
setup. The seven pairwise runs take about 500 s of wall clock and write about
74 MB of logs.

With three executors, `HOST` also fires on rows with no slow host (02, 05,
07): a hot key or hot partition leaves one executor far above the median on
shuffle bytes. It is not a target there.

### Known misses

38 of the 48 tags the rows were designed for fire on the committed logs as
targets. The other 10 are recorded in the entry's `known_misses` with their
measured reason, rather than tuned to clear a threshold by a hair: nine do not
fire, and `STRAG` on 03 fires but not reliably. The figures below were
measured with sparkforensics built from main at commit 3fbd34b, which counts
killed speculative attempts that end after their stage (#71) and reads
`CSTOR` from block updates (#75), and hold for 0.2.4 as well.

| Row | Tag | Why |
|---|---|---|
| 01, 02 | `CSTOR` | caching is all or nothing: all 20 of 20 partitions of the persisted fact table stay cached (59.5 MB on 01, 653 MB on 02), per block updates; `CSTOR` needs some but under 90% cached |
| 04, 07 | `CSTOR` | none of the 20 partitions is cached (no `rdd_*` block update at all): at `spark.memory.fraction=0.02` each partition is larger than storage memory |
| 02 | `SKEW` | join stage P95/median stays under the floor of 3; the hot key is 1 task of 2000, below P95 |
| 03 | `SPEC` | no loser is counted (floor: 5 losers and 60 s in one stage): the killed original attempts of speculated tasks have no TaskEnd event in the log, so the parser has no loser to count |
| 03 | `STRAG` | on its floor (over 2.5% of a stage's tasks straggling, waste over 0.5% of the run): fires, but only when the slow worker registers in time for the first map stage |
| 04 | `HOST` | the slow host's executor completed no task in any stage (only the two fast hosts ran tasks), so no slowdown is visible |
| 05 | `SPEC` | no counted loser, against a floor of 5 losers and 60 s; with no slow host the only slow task is the hot key's |
| 07 | `SPEC` | no counted loser, against a floor of 5 losers and 60 s; with no slow host and no injected skew, no task lags far enough behind the stage's median to be copied |

Some fired targets are timing-dependent as well. Across three Docker runs of
the final configuration, `SPEC` on 01 and `SKEW` on 06 each missed once, and pairwise-07
once lost an executor to an out-of-memory error while merging its spill
files. A regeneration can land on a different set, so rerun
`scripts/verify_detectors.py` after one and update `targets_detectors` and
`known_misses` to what the new logs show.

## The failure scenarios

Four more runs sit outside the pairwise matrix, so they leave it untouched.
Each is the baseline config plus one `failure` mode, which replaces the join
workload with a small job that fails on purpose (`FAILURE_SCENARIOS` in
`src/corpus/matrix.py`, implemented in `workload/generate_events.py`):

| Run | What happens | Targets |
|---|---|---|
| `failure-task-retry` | every task fails its first attempt and succeeds on the retry | `RETRY` |
| `failure-stage-abort` | 4 of a stage's 20 tasks fail on every attempt, aborting the stage | `FAIL`, `SFAIL` |
| `failure-job` | one job of three fails; the driver catches it and ends cleanly | `JOBS` |
| `failure-killed-run` | the driver JVM halts after one job, so the log has no application-end event | `INCMP` |

Which attempts fail depends only on the partition index and the task attempt
number, never on timing, so every run fails the same way. The workload raises
if an injected failure does not fail its job, and `run_generation.py` expects
exit code 137 from the killed run and 0 from every other, so a scenario that
stops failing as designed breaks generation instead of producing a quietly
wrong log.

## The event-log scenarios

Every other run pins `spark.eventLog.rolling.enabled` and
`spark.eventLog.compress` to false, so the corpus ships plain single-file
NDJSON. A Spark 4 cluster writes neither: its logs are rolled into a directory
and zstd-compressed. Five more runs on the scenario line keep what Spark wrote
(`EVENT_LOG_SCENARIOS` in `src/corpus/matrix.py`), so the readers for each
encoding have a real log to test against.

| Run | Layout | Compression |
|---|---|---|
| `eventlog-spark4-default` | rolling directory | zstd (Spark's defaults, only the roll size set) |
| `eventlog-rolling` | rolling directory | none |
| `eventlog-zstd` | single file | zstd |
| `eventlog-lz4` | single file | lz4 |
| `eventlog-snappy` | single file | snappy |

Each runs the baseline workload at 1000 shuffle partitions, about 8 MB of
plain events. The rolling runs set `spark.eventLog.rolling.maxFileSize=2m`, the
minimum, which counts uncompressed bytes, so the log spans four or five
`events_N_*` files whatever the codec.

They are stored as produced. A compressed file is `logs/<id>.<codec suffix>`
and a rolling log is the `eventlog_v2_<app>` directory under `logs/<id>/`; the
catalog entry's `path` points at it, and `log_layout` (`single-file` or
`rolling-dir`) and `compression` record the encoding. Entries for plain logs
have neither field. A directory's `checksum` is the SHA-256 of a sorted list of
each file's relative path and SHA-256, not of any one file. `validate_event_log`
in `src/corpus/validate.py` checks all of these (it decodes zstd, lz4 and
snappy with `cramjam`, using the framing of the JVM libraries Spark wraps them
in); `validate_ndjson_event_log` accepts plain text only.

These runs target no detectors, so they add nothing to the tag counts above.

## The Delta DML scenarios

Five runs on the scenario line give the corpus Delta write statements beyond
the baseline overwrite. Each seeds a Delta table of 1M rows
(partitioned by `bucket`, 4 buckets) and runs DML against it
(`DML_SCENARIOS` in `src/corpus/matrix.py`, `--dml` in
`workload/generate_events.py`). Each run checks the table's row counts at the
end, so a statement that silently did nothing fails the run.

| Run | Statement |
|---|---|
| `delta-merge-sql` | `MERGE INTO ... USING` a temp view, update matched, insert unmatched |
| `delta-merge-api` | the same merge through `DeltaTable.merge` |
| `delta-update` | `UPDATE ... WHERE id % 10 = 0` |
| `delta-delete` | `DeltaTable.delete("id % 4 = 0")` |
| `delta-concurrent-merge` | two threads of one session merge buckets 0 and 1 at once |

In the concurrent run each merge's `ON` clause pins its own partition, so the
two transactions touch disjoint files and both commit; the jobs carry the
descriptions `merge bucket 0` and `merge bucket 1`, and their file-scan phases
overlap in the log. These runs target no detectors.

## The cache scenarios

Two more standalone runs give the cache-storage detector (`CSTOR`) logs that
record where each cached partition was stored (`CACHE_SCENARIOS` in
`src/corpus/matrix.py`). Each is the baseline config with the fact table
persisted, read by a second action after the join (`--second-action reread`),
under `storage_pressure`: the `STORAGE_PRESSURE_CONFS` in
`src/corpus/orchestration.py` shrink unified memory below what the table
needs, and set `spark.eventLog.logBlockUpdates.enabled=true`. Without that flag
the log has no `SparkListenerBlockUpdated` events, and the cache fields of
`RDD Info` that modern Spark writes are always 0, so no other log in the corpus
says what was cached.

| Run | Storage level | What happens |
|---|---|---|
| `cache-memory-only` | `MEMORY_ONLY` | partitions that do not fit are dropped, so only some stay cached |
| `cache-memory-and-disk` | `MEMORY_AND_DISK` | partitions that do not fit are written to disk instead |

## The showcase scenario

One more standalone run (`SHOWCASE_SCENARIOS` in `src/corpus/matrix.py`) is
sized so sparkforensics reports its findings in core-hours. It is the
`showcase-sample` log, the sample run for the sparkforensics site.

It runs 400M fact rows with one hot key holding 80% of them, on five
single-core executors with static allocation. `compose.showcase.yaml` caps
the whole cluster at 2 CPUs and about 6 GB, so the run takes about 23 minutes
and leaves the host responsive: pass it to `docker compose` after
`compose.yaml` (the run's `compose_override`). The hot key's reduce task runs
alone for about 20 minutes, spills about 10 GB and holds a 1.6 GB shuffle
partition, while the other four executors sit idle. The analyzer reports 70%
of the allocated core-time as idle (1.3 core-h), plus `SPILL`, `SHFL`,
`PART`, `STRAG` and `HOST`.

Two Spark confs keep the run alive on a 512m executor heap: the hot task spills
about 150 files, and merging them opens a reader per file, which runs out of
heap unless sorter read-ahead is off and execution gets 90% of the unified
pool. `SKEW` is a known miss: the hot task is one of 200, so there is no
spread for the detector to measure.

## The savings scenarios

Eight more runs on the scenario line each make one detector fire with a large estimated saving: tens of seconds and a good share of the run, where the baseline workload saves a fraction of a second (`SAVINGS_SCENARIOS` in `src/corpus/matrix.py`, `--savings` in `workload/generate_events.py`).

The analyzer clips a claim to the part of a stage above its physical floor: the longest task, or the stage's task time spread over every core. A CPU-bound stage on a busy cluster has no room to save. These runs use tasks that sleep in proportion to their rows, or for a set time, on task slots that sit idle for the rest of the stage.

| Run | Type | What happens | Saving, run |
|---|---|---|---|
| `savings-skew` | skew | 80% of 8M rows share one key; the hot task sleeps 2 minutes, the other 15 about 3 s | 115 s, 281 s |
| `savings-partition-sizing` | partitionSizing | 1.5 GB shuffled into 4 partitions on 8 task slots | 80 s, 224 s |
| `savings-retry-waste` | retryWaste | 2 of 8 tasks fail their first 2 attempts after 45 s | 45 s, 198 s |
| `savings-speculation-waste` | speculationWaste | 6 slow originals beat their speculative copies, which are killed | 120 s core time, 312 s |
| `savings-small-files` | smallFiles | 5000 Parquet files of 100 rows each, written, then read back | 41 s, 105 s |
| `savings-tiny-task` | tinyTask | 24000 tasks of a hundred rows | 29 s, 92 s |
| `savings-nested-loop-join` | nestedLoopJoin | 3M rows against 13.5K broadcast rows on a band condition | 27 s, 178 s |
| `savings-under-broadcast` | underBroadcast | a hinted sort-merge join of a 240 MB side | 1.9 s, 15 s |

The figures are the sparkforensics 0.14.0 wall-clock estimates (core time for speculation). All but `savings-under-broadcast` clear 26 s.

`savings-under-broadcast` records its small saving under `known_saving_misses`, keyed by the rule `underBroadcast`. The estimate prices one broadcast at 125 MB/s and flags build sides up to 1 GiB only, so it cannot exceed 8.6 s.

`savings-speculation-waste` targets no tag. The pinned CLI (0.2.4) does not count the copies Spark kills after the stage ends, so `SPEC` fires only under 0.14.0.

The `PLAN` tag covers smallFiles, nestedLoopJoin and underBroadcast, so the catalog tags those runs `PLAN`. The pinned CLI does not score nestedLoopJoin, and `PLAN` fires on its run from a duplicate-subtree finding.

The cluster fits a laptop: workers of 1 CPU and 2 GB, a 512 MB master and a 1.5 GB driver (`SAVINGS_MEMORY`). Scenarios with idle slots run 8 task slots on the two workers. The speculation run adds a third worker, because Spark copies a slow task onto a different host than its original.

`small-files` and `tiny-task` write zstd event logs. The speculation run waits 15 s before stopping, so the killed copies reach the log.

## License

FSL-1.1-MIT, see [LICENSE](LICENSE). The generated logs live in the data repo and carry their own terms.
