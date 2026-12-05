"""compose.yaml and env_for_run() are two halves of one contract: every ${VAR}
the compose file interpolates has to be a key env_for_run() produces, or the
run silently comes up misconfigured (an unset ${VAR} interpolates to an empty
string -- an empty bind-mount path, or a --conf with no value).

Also pins the handful of literal --conf flags that were each added to fix a
real, separately-diagnosed failure, so a future edit to the command block
can't quietly drop one.
"""
from pathlib import Path
import re
import shlex

import yaml

from corpus.matrix import Run
from corpus.orchestration import env_for_run

COMPOSE_PATH = Path(__file__).resolve().parent.parent / "compose.yaml"
COMPOSE_TEXT = COMPOSE_PATH.read_text()
COMPOSE_SERVICES = yaml.safe_load(COMPOSE_TEXT)["services"]


def representative_run() -> Run:
    return Run(
        id="test", spark_version="3.5.3", table_format="parquet", scenario="baseline",
        config={
            "aqe": True, "shuffle_partitions": 200, "dynamic_allocation": True,
            "speculation": False, "slow_host": False, "skew": "none", "caching": "none",
        },
    )


def test_every_compose_variable_is_produced_by_env_for_run():
    referenced = set(re.findall(r"\$\{(\w+)\}", COMPOSE_TEXT))
    produced = set(env_for_run(representative_run(), Path("/tmp/x"), Path("/tmp/y")))
    assert referenced, "expected compose.yaml to interpolate at least one variable"
    assert referenced - produced == set()


def test_env_for_run_values_are_all_non_empty_strings():
    env = env_for_run(representative_run(), Path("/tmp/x"), Path("/tmp/y"))
    for key, value in env.items():
        assert isinstance(value, str), key
        # PACKAGES_FLAG/TABLE_FORMAT_CONF_FLAGS are legitimately empty for
        # parquet, and SCENARIO_CONF_FLAGS outside the cache and pairwise
        # scenarios; every other variable becoming empty would break the run.
        if key not in {"PACKAGES_FLAG", "TABLE_FORMAT_CONF_FLAGS", "SCENARIO_CONF_FLAGS"}:
            assert value != "", key


def test_hard_won_conf_flags_are_still_present():
    # Comment-only mentions (e.g. this repo's own explanatory comments citing
    # a flag by name) must not satisfy this check: only a real --conf line
    # proves the flag itself, not just a note about it, is still there.
    command_lines = "\n".join(
        line for line in COMPOSE_TEXT.splitlines() if not line.lstrip().startswith("#")
    )
    for flag in (
        # Ivy's cache must point somewhere writable: the spark user has no HOME.
        "spark.jars.ivy=",
        # Without this every join broadcasts and no shuffle is ever produced.
        "spark.sql.autoBroadcastJoinThreshold=-1",
        # Without this, AQE erases the real shuffle's partition count back
        # down to a handful on every aqe=true row.
        "spark.sql.adaptive.coalescePartitions.enabled=false",
        # Without this, dynamic allocation can reclaim an executor holding
        # shuffle data the real shuffle now produces.
        "spark.dynamicAllocation.shuffleTracking.enabled=true",
    ):
        assert flag in command_lines, flag


def test_plain_ndjson_event_log_is_the_default():
    """Spark 4 rolls and compresses event logs by default; only the event-log
    scenarios may opt in, so every other run keeps the single plain file."""
    flags = env_for_run(representative_run(), Path("/tmp/x"), Path("/tmp/y"))["EVENT_LOG_CONF_FLAGS"]
    assert "--conf spark.eventLog.rolling.enabled=false" in flags
    assert "--conf spark.eventLog.compress=false" in flags


WORKER_CORES = {"spark-worker-1": "2", "spark-worker-2": "${WORKER_2_CORES}", "spark-worker-3": "${WORKER_3_CORES}"}


def worker_shell_command(service: str) -> str:
    entrypoint = COMPOSE_SERVICES[service]["entrypoint"]
    assert entrypoint[:2] == ["/bin/sh", "-c"], service
    assert len(entrypoint) == 3, service
    return entrypoint[2]


def test_every_worker_advertises_an_explicit_core_count():
    """The slow-host axis works by throttling worker-2's CPU quota while it
    advertises a fixed number of task slots; left to auto-detect, the Worker
    JVM would derive its cores from that quota and just take fewer tasks
    instead of running them more slowly."""
    for service, cores in WORKER_CORES.items():
        args = shlex.split(worker_shell_command(service).split("; exec ", 1)[1])
        assert "org.apache.spark.deploy.worker.Worker" in args, service
        assert args[args.index("--cores") + 1] == cores, service


def test_every_worker_waits_out_the_start_delay():
    """COLD needs the first stage submitted with no executor alive, which the
    cold-start rows get by holding every worker back."""
    for service in WORKER_CORES:
        assert worker_shell_command(service).startswith("sleep ${WORKER_START_DELAY}; exec "), service


SHOWCASE_PATH = COMPOSE_PATH.parent / "compose.showcase.yaml"
SHOWCASE_TEXT = SHOWCASE_PATH.read_text()
SHOWCASE_SERVICES = yaml.safe_load(SHOWCASE_TEXT)["services"]
# The showcase cluster's budget on a shared laptop: 2 CPUs and about 6 GB.
SHOWCASE_MAX_CPUS = 2.0
SHOWCASE_MAX_MEMORY_MB = 6 * 1024


def interpolated_variables(node) -> set[str]:
    if isinstance(node, dict):
        return set().union(*map(interpolated_variables, node.values()))
    if isinstance(node, list):
        return set().union(*map(interpolated_variables, node))
    if isinstance(node, str):
        return set(re.findall(r"\$\{?(\w+)", node.replace("$$", "")))
    return set()


def test_every_showcase_variable_is_produced_by_env_for_run():
    referenced = interpolated_variables(yaml.safe_load(SHOWCASE_TEXT))
    assert referenced, "expected compose.showcase.yaml to interpolate at least one variable"
    produced = set(env_for_run(representative_run(), Path("/tmp/x"), Path("/tmp/y")))
    assert referenced - produced == set()


def test_showcase_services_cover_every_worker_a_run_starts():
    from corpus.matrix import SHOWCASE_WORKERS

    workers = {name for name in SHOWCASE_SERVICES if name.startswith("spark-worker-")}
    assert workers == {f"spark-worker-{i}" for i in range(1, SHOWCASE_WORKERS + 1)}


def test_showcase_cluster_stays_within_its_cpu_and_memory_budget():
    def to_mb(memory: str) -> float:
        return float(memory[:-1]) * (1024 if memory.endswith("g") else 1)

    limits = [s["deploy"]["resources"]["limits"] for s in SHOWCASE_SERVICES.values()]
    assert sum(float(limit["cpus"]) for limit in limits) <= SHOWCASE_MAX_CPUS
    assert sum(to_mb(limit["memory"]) for limit in limits) <= SHOWCASE_MAX_MEMORY_MB


def test_showcase_workers_advertise_one_core_and_bounded_memory():
    for name, service in SHOWCASE_SERVICES.items():
        if not name.startswith("spark-worker-"):
            continue
        args = shlex.split(service["entrypoint"][2].split("; exec ", 1)[1])
        assert args[args.index("--cores") + 1] == "1", name
        assert "--memory" in args, name
        assert service["entrypoint"][2].startswith("sleep ${WORKER_START_DELAY}; exec "), name
