"""Baseline and pairwise scenario definitions for the generation matrix.

The seven pairwise rows are a Taguchi L8(2^7) orthogonal array over
(aqe, shuffle_partitions, dynamic_allocation, speculation, slow_host, skew,
caching): the minimal covering design guaranteeing every pairwise combination
of the seven axes appears at least once. The all-baseline 8th row is dropped
since baseline_runs() already covers it. Do not add an 8th axis without
regenerating this whole table: L8 only covers 7 two-level factors, so an
eighth would silently stop being pairwise-covered.

Each row also carries the detector tags it makes fire, so a regenerated
corpus can be checked for signal rather than just for having run:
scripts/verify_detectors.py records the tags that actually fire next to these.
Tags a row was designed for but does not reach are kept as known_misses.
"""
from __future__ import annotations

from dataclasses import dataclass, field

TABLE_FORMATS = ("parquet", "delta", "iceberg")

BASELINE_CONFIG = {
    "aqe": True,
    "shuffle_partitions": 200,
    "dynamic_allocation": True,
    "speculation": False,
    "slow_host": False,
    "skew": "none",
    "caching": "none",
}


@dataclass(frozen=True)
class Run:
    id: str
    spark_version: str
    table_format: str
    scenario: str
    config: dict
    targets_detectors: list[str] = field(default_factory=list)
    known_misses: dict[str, str] = field(default_factory=dict)
    known_saving_misses: dict[str, str] = field(default_factory=dict)


def baseline_runs(versions: dict[str, str]) -> list[Run]:
    """One baseline per table format for each pinned Spark version. The id is
    keyed by the minor line, so a patch bump keeps the id and only changes
    spark_version."""
    return [
        Run(
            id=f"spark-{line}-{fmt}-baseline",
            spark_version=version,
            table_format=fmt,
            scenario="baseline",
            config=dict(BASELINE_CONFIG),
        )
        for line, version in versions.items()
        for fmt in TABLE_FORMATS
    ]


@dataclass(frozen=True)
class ScenarioTemplate:
    """targets_detectors lists the tags the scenario makes fire on its
    committed log. known_misses maps each tag the scenario was designed for
    but does not reach to why, with the measured distance from the floor, so
    a miss is recorded instead of hidden or tuned away. known_saving_misses
    maps each detector rule (such as underBroadcast) whose estimated saving
    the scenario was designed to make large, but does not, to the measured
    reason."""

    id: str
    config: dict
    targets_detectors: list[str]
    known_misses: dict[str, str] = field(default_factory=dict)
    known_saving_misses: dict[str, str] = field(default_factory=dict)


# Scale knobs every pairwise row shares, on top of its L8 axes. The baseline
# workload is too small for most detector floors, so each pairwise row runs
# on a third worker (HOST needs at least 3 hosts or executors), splits its
# map stages into 20 tasks (HOST also needs a stage of 15 or more), and, by
# default, runs 10M rows with 8 extra columns of random doubles, which gives
# the join about 680 MiB of shuffle (SHFL needs 50 MiB; PART a 256 MiB
# partition). Rows that need more override row_count or payload_columns.
PAIRWISE_SCALE = {
    "third_worker": True,
    "row_count": 10_000_000,
    "payload_columns": 8,
}
PAIRWISE_SPARK_CONFS = {"spark.default.parallelism": "20"}

# Per-knob confs, each for the rows whose targets need it.
# SPEC counts losing speculative attempts only once they add up to 60 s;
# starting speculation at 12 s makes every loser at least that old.
SPECULATION_CONFS = {"spark.speculation.minTaskRuntime": "12s"}
# About 7 MB of execution memory per task, so the join spills (SPILL).
SPILL_CONFS = {"spark.memory.fraction": "0.02"}
# Without block updates the log does not say where cached partitions went,
# and CSTOR has nothing to measure on Spark 2.3 or later.
BLOCK_UPDATE_CONFS = {"spark.eventLog.logBlockUpdates.enabled": "true"}

# COLD needs the first executor to arrive more than 30 s after the first
# stage; the workers sleep this long before starting (see compose.yaml).
COLD_START_DELAY_S = 45

# The caching rows read the fact table back from Parquet and count it again
# after the join: CACHE counts file-scan relations read by two or more SQL
# executions, and a spark.range source is not a file scan.
CACHE_REUSE = {"fact_source": "parquet", "second_action": "count"}

# Why the caching rows miss CSTOR, which flags an RDD with some but under 90%
# of its partitions cached. Caching here is all or nothing: without a memory
# cap the fact table fits whole, and under spark.memory.fraction=0.02 not one
# partition does, so there is no partial cache to flag.
CSTOR_FITS_WHOLE = (
    "caching is all or nothing: all 20 of 20 partitions of the persisted fact table "
    "stay cached ({size}), per block updates; CSTOR needs some but under 90% of "
    "partitions cached"
)
CSTOR_FITS_NOTHING = (
    "caching is all or nothing: none of the 20 partitions of the persisted fact table "
    "is cached (no rdd_* block update at all), because at spark.memory.fraction=0.02 "
    "each partition is larger than storage memory; CSTOR needs some but under 90% of "
    "partitions cached"
)


def pairwise_config(axes: dict, *confs: dict, **knobs) -> dict:
    """One pairwise row's config: its seven L8 axes, the shared scale knobs,
    any per-row overrides, and the merged spark_confs."""
    spark_confs = dict(PAIRWISE_SPARK_CONFS)
    for conf in confs:
        spark_confs.update(conf)
    return {**axes, **PAIRWISE_SCALE, **knobs, "spark_confs": spark_confs}


PAIRWISE_SCENARIOS: list[ScenarioTemplate] = [
    # 50M narrow rows, so the hot key's join task runs long enough to keep
    # the stage open while the slow host's speculated tail is killed.
    ScenarioTemplate(
        id="pairwise-01",
        config=pairwise_config(
            {
                "aqe": True, "shuffle_partitions": 200, "dynamic_allocation": True,
                "speculation": True, "slow_host": True, "skew": "injected",
                "caching": "memory-only",
            },
            SPECULATION_CONFS, BLOCK_UPDATE_CONFS,
            row_count=50_000_000, payload_columns=0, **CACHE_REUSE,
        ),
        targets_detectors=["SPEC", "HOST", "STRAG", "SKEW", "CACHE"],
        known_misses={"CSTOR": CSTOR_FITS_WHOLE.format(size="59.5 MB")},
    ),
    ScenarioTemplate(
        id="pairwise-02",
        config=pairwise_config(
            {
                "aqe": True, "shuffle_partitions": 2000, "dynamic_allocation": False,
                "speculation": False, "slow_host": False, "skew": "injected",
                "caching": "memory-only",
            },
            BLOCK_UPDATE_CONFS,
            worker_start_delay_s=COLD_START_DELAY_S, **CACHE_REUSE,
        ),
        targets_detectors=["PART", "TINY", "UTIL", "COLD", "CACHE"],
        known_misses={
            "SKEW": "join stage P95/median stays under the floor of 3; the one hot key is a "
            "single task of 2000, below P95",
            "CSTOR": CSTOR_FITS_WHOLE.format(size="653 MB"),
        },
    ),
    # No injected skew: 4 equally common join keys put all the data in 4 of
    # the 2000 partitions, 16M rows making each one about 270 MiB (PART).
    ScenarioTemplate(
        id="pairwise-03",
        config=pairwise_config(
            {
                "aqe": True, "shuffle_partitions": 2000, "dynamic_allocation": False,
                "speculation": True, "slow_host": True, "skew": "none",
                "caching": "none",
            },
            SPECULATION_CONFS,
            row_count=16_000_000, join_cardinality=4, worker_start_delay_s=COLD_START_DELAY_S,
        ),
        targets_detectors=["PART", "TINY", "UTIL", "COLD", "HOST"],
        known_misses={
            "SPEC": "no loser is counted (floor: 5 losers and 60 s in one stage): the killed "
            "original attempts of speculated tasks have no TaskEnd event in the log, so "
            "the parser has no loser to count",
            "STRAG": "on its floor (more than 2.5% of a stage's tasks straggling, with "
            "waste above 0.5% of the run): it fires, but only when the slow worker "
            "registers in time for the first map stage",
        },
    ),
    ScenarioTemplate(
        id="pairwise-04",
        config=pairwise_config(
            {
                "aqe": False, "shuffle_partitions": 200, "dynamic_allocation": False,
                "speculation": False, "slow_host": True, "skew": "none",
                "caching": "memory-only",
            },
            SPILL_CONFS, BLOCK_UPDATE_CONFS,
            worker_start_delay_s=COLD_START_DELAY_S, **CACHE_REUSE,
        ),
        targets_detectors=["SHFL", "SPILL", "UTIL", "COLD", "STRAG", "CACHE"],
        known_misses={
            "HOST": "the slow host's executor completed no task in any stage (only the "
            "two fast hosts ran tasks), so no slowdown is visible",
            "CSTOR": CSTOR_FITS_NOTHING,
        },
    ),
    ScenarioTemplate(
        id="pairwise-05",
        config=pairwise_config(
            {
                "aqe": False, "shuffle_partitions": 200, "dynamic_allocation": False,
                "speculation": True, "slow_host": False, "skew": "injected",
                "caching": "none",
            },
            SPECULATION_CONFS, SPILL_CONFS,
            worker_start_delay_s=COLD_START_DELAY_S,
        ),
        targets_detectors=["SHFL", "SPILL", "UTIL", "COLD", "SKEW"],
        known_misses={
            "SPEC": "no counted loser, against a floor of 5 losers and 60 s; with no slow "
            "host the only slow task is the hot key's",
        },
    ),
    ScenarioTemplate(
        id="pairwise-06",
        config=pairwise_config(
            {
                "aqe": False, "shuffle_partitions": 2000, "dynamic_allocation": True,
                "speculation": False, "slow_host": True, "skew": "injected",
                "caching": "none",
            },
            SPILL_CONFS,
        ),
        targets_detectors=["SHFL", "SPILL", "PART", "TINY", "HOST", "STRAG", "SKEW"],
    ),
    # Same 4-key shape as pairwise-03.
    ScenarioTemplate(
        id="pairwise-07",
        config=pairwise_config(
            {
                "aqe": False, "shuffle_partitions": 2000, "dynamic_allocation": True,
                "speculation": True, "slow_host": False, "skew": "none",
                "caching": "memory-only",
            },
            SPECULATION_CONFS, SPILL_CONFS, BLOCK_UPDATE_CONFS,
            row_count=16_000_000, join_cardinality=4, **CACHE_REUSE,
        ),
        targets_detectors=["SHFL", "SPILL", "PART", "TINY", "CACHE"],
        known_misses={
            "SPEC": "no counted loser, against a floor of 5 losers and 60 s; with no slow "
            "host and no injected skew, no task lags far enough behind the stage's "
            "median to be copied",
            "CSTOR": CSTOR_FITS_NOTHING,
        },
    ),
]


def pairwise_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="parquet",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
            known_misses=t.known_misses,
        )
        for t in PAIRWISE_SCENARIOS
    ]


# Standalone runs, outside the L8 array above: each is the baseline config
# plus one "failure" mode that makes the workload fail on purpose, so the
# failure detectors see logs a real cluster produced. The failures are keyed
# on partition index and task attempt number, never on timing; see
# workload/generate_events.py. A config without a "failure" key runs the
# normal workload.
FAILURE_SCENARIOS: list[ScenarioTemplate] = [
    # Every task fails its first attempt and succeeds on the retry.
    ScenarioTemplate(
        id="failure-task-retry",
        config={**BASELINE_CONFIG, "failure": "task-retry"},
        targets_detectors=["RETRY"],
    ),
    # A few tasks of one stage fail on every attempt, aborting the stage.
    ScenarioTemplate(
        id="failure-stage-abort",
        config={**BASELINE_CONFIG, "failure": "stage-abort"},
        targets_detectors=["FAIL", "SFAIL"],
    ),
    # One job of three fails; the application carries on and ends cleanly.
    ScenarioTemplate(
        id="failure-job",
        config={**BASELINE_CONFIG, "failure": "job-failure"},
        targets_detectors=["JOBS"],
    ),
    # The driver JVM halts mid-run, so the log has no application-end event.
    ScenarioTemplate(
        id="failure-killed-run",
        config={**BASELINE_CONFIG, "failure": "killed"},
        targets_detectors=["INCMP"],
    ),
]


def failure_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="parquet",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
        )
        for t in FAILURE_SCENARIOS
    ]


# Standalone runs, outside the L8 array above: the baseline config with the
# fact table persisted, read again by a second action, and run under too
# little storage memory to hold it, so caching partly fails. storage_pressure
# also turns on block-update logging (see src/corpus/orchestration.py): the
# cache detector reads what was stored where from SparkListenerBlockUpdated
# events, which Spark only writes to the event log when asked to.
CACHE_SCENARIOS: list[ScenarioTemplate] = [
    # Partitions that do not fit are dropped, so only some stay cached.
    ScenarioTemplate(
        id="cache-memory-only",
        config={
            **BASELINE_CONFIG, "caching": "memory-only",
            "second_action": "reread", "storage_pressure": True,
        },
        targets_detectors=["CSTOR"],
    ),
    # Partitions that do not fit in memory are written to disk instead.
    ScenarioTemplate(
        id="cache-memory-and-disk",
        config={
            **BASELINE_CONFIG, "caching": "memory-and-disk",
            "second_action": "reread", "storage_pressure": True,
        },
        targets_detectors=["CSTOR"],
    ),
]


def cache_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="parquet",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
        )
        for t in CACHE_SCENARIOS
    ]


# Spark 4 writes event logs rolled into a directory and zstd-compressed unless
# told otherwise, which is what a Spark 4 cluster's logs look like; every other
# run pins both off (DEFAULT_EVENT_LOG_CONFS in src/corpus/orchestration.py).
# These runs keep what Spark wrote, so the readers for each encoding have a
# real log. event_log_confs is the complete set of event-log confs for the run.
# Rolling needs a log over spark.eventLog.rolling.maxFileSize, whose minimum is
# 2m and which counts uncompressed bytes: 1000 shuffle partitions give about 8
# MB, so the rolled logs span several files whatever the codec.
EVENT_LOG_ROLL_SIZE = {"spark.eventLog.rolling.maxFileSize": "2m"}
EVENT_LOG_CONFIG = {**BASELINE_CONFIG, "shuffle_partitions": 1000}


def _single_file(codec: str) -> dict[str, str]:
    return {
        "spark.eventLog.rolling.enabled": "false",
        "spark.eventLog.compress": "true",
        "spark.eventLog.compression.codec": codec,
    }


EVENT_LOG_SCENARIOS: list[ScenarioTemplate] = [
    # Nothing overridden but the roll size: Spark 4's own default encoding.
    ScenarioTemplate(
        id="eventlog-spark4-default",
        config={**EVENT_LOG_CONFIG, "event_log_confs": dict(EVENT_LOG_ROLL_SIZE)},
        targets_detectors=[],
    ),
    ScenarioTemplate(
        id="eventlog-rolling",
        config={
            **EVENT_LOG_CONFIG,
            "event_log_confs": {
                "spark.eventLog.rolling.enabled": "true",
                "spark.eventLog.compress": "false",
                **EVENT_LOG_ROLL_SIZE,
            },
        },
        targets_detectors=[],
    ),
    *[
        ScenarioTemplate(
            id=f"eventlog-{codec}",
            config={**EVENT_LOG_CONFIG, "event_log_confs": _single_file(codec)},
            targets_detectors=[],
        )
        for codec in ("zstd", "lz4", "snappy")
    ],
]


def event_log_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="parquet",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
        )
        for t in EVENT_LOG_SCENARIOS
    ]


# Delta DML runs on a seeded Delta table, partitioned by bucket; see
# workload/generate_events.py. The target table is row_count rows, small
# enough that a rewrite stays quick. concurrent-merge runs two merges in two
# threads of one session, each pinned to its own partition so both commit.
DML_CONFIG = {**BASELINE_CONFIG, "row_count": 1_000_000}
DML_SCENARIOS: list[ScenarioTemplate] = [
    ScenarioTemplate(
        id=f"delta-{mode}", config={**DML_CONFIG, "dml": mode}, targets_detectors=[]
    )
    for mode in ("merge-sql", "merge-api", "update", "delete", "concurrent-merge")
]


# One standalone run sized for the sparkforensics site's sample log: five
# single-core executors (compose.showcase.yaml) on 2 CPUs and about 6 GB, a
# join with one hot key holding 80% of the fact table, and static allocation.
# The hot key's reduce task runs alone for most of the run while the other
# executors sit idle, so the analyzer reports skew, spill, a straggler and idle
# capacity worth core-hours, from a run the host can carry for tens of minutes.
SHOWCASE_COMPOSE_OVERRIDE = "compose.showcase.yaml"
SHOWCASE_WORKERS = 5
# The hot reduce task sorts hundreds of millions of rows in the executor's
# execution memory and spills a 128 MiB file per fill, about 150 of them.
# Merging the spills opens a reader per file, and with read-ahead on each
# reader allocates two 1 MB buffers, which exhausts the 512m heap (the
# executor dies with an OutOfMemoryError, exit code 52). Read-ahead off halves
# that, and execution gets 90% of the unified pool and no storage reserve.
SHOWCASE_SPARK_CONFS = {
    "spark.executor.memory": "512m",
    "spark.driver.memory": "640m",
    "spark.default.parallelism": "40",
    "spark.memory.fraction": "0.9",
    "spark.memory.storageFraction": "0.0",
    "spark.unsafe.sorter.spill.read.ahead.enabled": "false",
}
SHOWCASE_SCENARIOS: list[ScenarioTemplate] = [
    ScenarioTemplate(
        id="showcase-sample",
        config={
            **BASELINE_CONFIG,
            "dynamic_allocation": False,
            "aqe": False,
            "skew": "injected",
            "row_count": 400_000_000,
            "payload_columns": 0,
            "workers": SHOWCASE_WORKERS,
            "compose_override": SHOWCASE_COMPOSE_OVERRIDE,
            "spark_confs": dict(SHOWCASE_SPARK_CONFS),
        },
        targets_detectors=["UTIL", "SPILL", "SHFL", "STRAG", "PART"],
        known_misses={
            "SKEW": "the hot key's reduce task is one task of 200, so the task-duration "
            "distribution has no spread for SKEW to measure; PART reports the same "
            "partition as 485x the median",
        },
    ),
]


def showcase_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="parquet",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
            known_misses=t.known_misses,
        )
        for t in SHOWCASE_SCENARIOS
    ]


def dml_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="delta",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
        )
        for t in DML_SCENARIOS
    ]


# Savings scenarios: one run per detector, each sized so the detector fires with
# a large estimated saving (tens of seconds, a good share of the run) and not a
# fraction of a second. The workload for each is in SAVINGS_SCENARIOS in
# workload/generate_events.py. They run on a cluster that fits a laptop: workers
# of one CPU and 2 GB each, a 512 MB master and a 1.5 GB driver, with one 1-core
# executor on each of two workers (spark.cores.max 2) unless a scenario says
# otherwise. The time comes from long tasks, not from cores. AQE and dynamic
# allocation are off so the plan and the executors stay as written.
SAVINGS_MEMORY = {
    "worker_cpu_limit": 1,
    "worker_mem_limit": "2g",
    "master_mem_limit": "512m",
    "submit_mem_limit": "1536m",
}
SAVINGS_SPARK_CONFS = {
    "spark.executor.memory": "1g",
    "spark.executor.memoryOverhead": "384m",
    "spark.driver.memory": "1g",
    "spark.executor.cores": "1",
    "spark.cores.max": "2",
    "spark.default.parallelism": "8",
}
SAVINGS_CONFIG = {
    **BASELINE_CONFIG, **SAVINGS_MEMORY,
    "aqe": False, "dynamic_allocation": False,
}


def savings_config(mode: str, *, spark_confs: dict | None = None, **knobs) -> dict:
    """A savings row's config. A spark_confs value of None drops the shared conf."""
    confs = {**SAVINGS_SPARK_CONFS, **(spark_confs or {})}
    confs = {key: value for key, value in confs.items() if value is not None}
    return {**SAVINGS_CONFIG, "savings": mode, **knobs, "spark_confs": confs}


# Scenarios whose tasks sleep or leave slots idle run 8 task slots on the same two
# 1-CPU workers: the second worker advertises 6 (worker_2_cores) and executors
# take every slot of their worker instead of one core.
MANY_SLOT_CONFS = {"spark.executor.cores": None, "spark.cores.max": None}

# Sleeping tasks hold no data, so three workers fit in the memory of two.
SLEEPING_TASK_MEMORY = {
    "spark.executor.memory": "512m",
    "spark.executor.memoryOverhead": "256m",
    "spark.driver.memory": "512m",
}

SAVINGS_SCENARIOS: list[ScenarioTemplate] = [
    ScenarioTemplate(
        id="savings-skew",
        config=savings_config("hot-key", spark_confs=MANY_SLOT_CONFS, worker_2_cores=6, skew="injected"),
        targets_detectors=["SKEW"],
    ),
    ScenarioTemplate(
        id="savings-partition-sizing",
        config=savings_config("few-big-partitions", spark_confs=MANY_SLOT_CONFS, worker_2_cores=6),
        targets_detectors=["PART"],
    ),
    ScenarioTemplate(
        id="savings-retry-waste",
        config=savings_config("retry-chain", spark_confs=MANY_SLOT_CONFS, worker_2_cores=6),
        targets_detectors=["RETRY"],
    ),
    ScenarioTemplate(
        id="savings-speculation-waste",
        config={
            **savings_config(
                "speculated-tail",
                spark_confs={
                    **MANY_SLOT_CONFS,
                    "spark.speculation.minTaskRuntime": "4s",
                    "spark.speculation.quantile": "0.5",
                    # Sleeping tasks read no records, so the efficiency check would never copy them.
                    "spark.speculation.efficiency.enabled": "false",
                    **SLEEPING_TASK_MEMORY,
                },
                third_worker=True, worker_2_cores=6, worker_3_cores=6,
                worker_mem_limit="1280m", submit_mem_limit="1g",
            ),
            "speculation": True,
        },
        targets_detectors=[],
        known_misses={
            "SPEC": "fires under sparkforensics 0.14.0 (120 s of core time over 6 losing copies) but "
            "not under the pinned 0.2.4, which does not count the copies Spark kills after the stage ends",
        },
    ),
    ScenarioTemplate(
        id="savings-small-files",
        # Thousands of tasks: a zstd event log is a tenth of the size.
        config=savings_config("many-small-files", event_log_confs=_single_file("zstd")),
        targets_detectors=["PLAN"],
    ),
    ScenarioTemplate(
        id="savings-tiny-task",
        config=savings_config("tiny-tasks", event_log_confs=_single_file("zstd")),
        targets_detectors=["TINY"],
    ),
    ScenarioTemplate(
        id="savings-nested-loop-join",
        config=savings_config("band-join"),
        targets_detectors=["PLAN"],
    ),
    ScenarioTemplate(
        id="savings-under-broadcast",
        config=savings_config(
            "hinted-merge-join",
            spark_confs={"spark.sql.autoBroadcastJoinThreshold": "2g"},
        ),
        targets_detectors=["PLAN"],
        known_saving_misses={
            "underBroadcast": "the estimate prices one broadcast of the build side at 125 MB/s "
            "and only build sides up to 1 GiB are flagged, so it never exceeds 8.6 s, under the 30 s "
            "a large saving needs; this 240 MB build side is scored 1.9 s on a 15 s run "
            "(sparkforensics 0.14.0)",
        },
    ),
]


def savings_runs(latest_version: str) -> list[Run]:
    return [
        Run(
            id=t.id,
            spark_version=latest_version,
            table_format="parquet",
            scenario=t.id,
            config=t.config,
            targets_detectors=t.targets_detectors,
            known_misses=t.known_misses,
            known_saving_misses=t.known_saving_misses,
        )
        for t in SAVINGS_SCENARIOS
    ]
