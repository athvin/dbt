"""Compare table layouts on a disposable local DuckFleet Compose deployment."""
import argparse
import collections
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid


def run(*args, cwd=None):
    result = subprocess.run(args, cwd=cwd, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"{args[0]} failed: {result.stderr[-1200:]}")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose-project", required=True)
    parser.add_argument("--dbt", default="dbt")
    parser.add_argument("--duckfleet", default="duckfleet")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cold-reads", action="store_true",
                        help="restart the disposable Compose worker before each cold read")
    parser.add_argument("--resume", action="store_true", help="resume this report and its existing local schema")
    args = parser.parse_args()
    prior = json.loads(args.output.read_text()) if args.resume else {}
    if args.output.exists() and not args.resume:
        parser.error("output already exists. Choose a fresh output or resume it")
    schema = prior.get("schema", "layout_bench_" + uuid.uuid4().hex[:12])
    if not re.fullmatch(r"layout_bench_[0-9a-f]{12}", schema):
        parser.error("invalid benchmark schema")
    proxy = args.compose_project + "-object-store-tls-1"
    postgres = args.compose_project + "-postgres-1"
    records = prior.get("measurements", [])

    def pg(database, sql):
        return run("docker", "exec", postgres, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                   "-U", "duckfleet", "-d", database, "-c", sql).strip()

    def docker_time():
        # Use the containers' clock for Docker log bounds. A laptop can suspend
        # between client calls while the Docker VM clock is catching up.
        return pg("platform", """select to_char(clock_timestamp() at time zone 'UTC',
                                  'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')""")

    def lake(sql, marker):
        return json.loads(run(args.duckfleet, "sql", f"/* {marker} */ {sql}", "--format", "json"))

    def metadata(table):
        text = pg("lake", f"""select count(*), min(f.file_size_bytes), max(f.file_size_bytes),
             sum(f.file_size_bytes) from ducklake_data_file f join ducklake_table t using(table_id)
             join ducklake_schema s using(schema_id) where t.table_name='{table}'
             and s.schema_name='{schema}' and t.end_snapshot is null and f.end_snapshot is null""")
        return dict(zip(("files", "smallest_file_bytes", "largest_file_bytes", "active_file_bytes"),
                        map(int, text.split("|"))))

    def restart_worker():
        worker = args.compose_project + "-worker-small-1"
        state = json.loads(run("docker", "inspect", worker))[0]
        labels = state["Config"]["Labels"]
        if labels.get("com.docker.compose.project") != args.compose_project or labels.get("com.docker.compose.service") != "worker-small":
            raise RuntimeError("cold reads require the named local Compose worker")
        run("docker", "restart", worker)
        request = urllib.request.Request(os.environ["DUCKFLEET_URL"].rstrip("/") + "/v1/workers",
                                         headers={"Authorization": "Bearer " + os.environ["DUCKFLEET_TOKEN"]})
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            if run("docker", "inspect", "--format", "{{.State.Health.Status}}", worker).strip() == "healthy":
                try:
                    with urllib.request.urlopen(request, timeout=5) as response:
                        workers = json.load(response)["workers"]
                except (urllib.error.URLError, TimeoutError):
                    workers = []
                if any(w.get("worker_id") == "small" and w.get("ready")
                       and w.get("state") == "ready" and not w.get("draining") for w in workers):
                    return
            time.sleep(1)
        raise RuntimeError("the gateway did not report a ready small worker after restart")

    def measure(table, phase, operation, expected=None, marker=None):
        if any(r["table"] == table and r["phase"] == phase for r in records):
            return
        if phase.startswith("cold_"):
            restart_worker()
        start = docker_time()
        clock = time.monotonic()
        status = "completed"
        try:
            result = operation()
        except RuntimeError as error:
            # A transport timeout can leave compaction running. Read its durable
            # outcome before observing files or measuring another phase.
            match = re.search(r"request_id: ([a-f0-9-]{36})", str(error))
            if phase != "compaction" or match is None:
                raise
            key = str(uuid.UUID(match.group(1)))
            deadline = time.monotonic() + 300
            while time.monotonic() < deadline:
                status = pg("platform", f"select status from query_history where query_id='{key}'")
                if status in {"timed_out", "succeeded", "failed", "cancelled"}:
                    break
                time.sleep(2)
            else:
                raise RuntimeError(f"compaction outcome still unknown for {key}") from error
            result = None
        wall = time.monotonic() - clock
        end = docker_time()
        if expected is not None and result != expected:
            raise ValueError(f"{table} {phase} returned {result}, expected {expected}")
        # Restrict to this unique schema and model. Never retain raw request URLs.
        logs = subprocess.run(["docker", "logs", "--since", start, "--until", end, proxy],
                              text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True).stdout
        methods = collections.Counter()
        received = 0
        for line in logs.splitlines():
            match = re.search(r'"(\w+) ([^ ]+) HTTP/[^"]+" (\d+) (\d+)', line)
            if not match:
                continue
            method, path, http_status, size = match.groups()
            if f"/{schema}/{table}" not in path:
                continue
            methods[f"{method}_{http_status}"] += 1
            if method == "GET":
                received += int(size)
        record = {"table": table, "phase": phase, "status": status, "seconds": round(wall, 3),
                  "started_at": start, "finished_at": end,
                  "object_requests": dict(methods), "object_get_body_bytes": received, **metadata(table)}
        if isinstance(result, str):
            billed = pg("platform", f"""select count(*), coalesce(sum(amount_micro_usd),0)
                  from usage_events where invocation_id='{uuid.UUID(result)}'""").split("|")
            record.update(meter_events=int(billed[0]), local_meter_micro_usd=int(billed[1]))
        elif marker:
            query = pg("platform", f"select query_id from query_history where sql like '/* {uuid.UUID(marker)} */%'")
            key = str(uuid.UUID(query))
            billed = pg("platform", f"""select count(*), coalesce(sum(amount_micro_usd),0)
                  from usage_events where execution_id='{key}'""").split("|")
            record.update(request_id=key, meter_events=int(billed[0]), local_meter_micro_usd=int(billed[1]))
        records.append(record)
        args.output.write_text(json.dumps({"schema": schema, "measurements": records}, indent=2) + "\n")
        print(table, phase, record["seconds"], "s", record["files"], "files", received, "GET bytes", flush=True)

    layouts = {"plain": ([], []), "partitioned": (["cohort"], []), "ordered": ([], ["id"]),
               "both": (["cohort"], ["id"]), "many": (["shard"], ["id"])}
    n = 524288
    total = n + 65536
    with tempfile.TemporaryDirectory(prefix="duckfleet-layout-project-") as work:
        project = Path(work)
        models = project / "models"
        models.mkdir()
        (project / "dbt_project.yml").write_text("name: layout_benchmark\nversion: '1.0'\nprofile: layout\n")
        (project / "profiles.yml").write_text(
            "layout:\n  target: trial\n  outputs:\n    trial:\n      type: duckfleet\n      database: lake\n"
            f"      schema: {schema}\n      threads: 1\n"
            "      endpoint: '{{ env_var(\"DUCKFLEET_URL\") }}'\n      token: '{{ env_var(\"DUCKFLEET_TOKEN\") }}'\n")
        for name, (parts, sort) in layouts.items():
            config = "materialized='incremental', incremental_strategy='append'"
            if parts:
                config += f", partitioned_by={parts!r}"
            if sort:
                config += f", sorted_by={sort!r}"
            (models / (name + ".sql")).write_text(
                "{{ config(" + config + ") }}\n"
                "select sequence, id, id%8 as cohort, id%256 as shard, md5(id::varchar) as payload\n"
                "from (select i as sequence, (i*65537)%1048576 as id from range({{ var('n') }}) t(i)) r\n"
                "{% if is_incremental() %}where sequence > (select max(sequence) from {{ this }}){% endif %}\n")
        def build(name, rows, refresh):
            command = [args.dbt, "build", "--select", name, "--profiles-dir", ".", "--vars", json.dumps({"n": rows})]
            if refresh:
                command.append("--full-refresh")
            run(*command, cwd=project)
            return json.loads((project / "target/run_results.json").read_text())["metadata"]["invocation_id"]

        for name in layouts:
            measure(name, "first_build", lambda: build(name, n, True))
        for name in reversed(layouts):
            measure(name, "append", lambda: build(name, total, False))
        for name in layouts:
            marker = str(uuid.uuid4())
            measure(name, "compaction", lambda: lake(
                f"call ducklake_merge_adjacent_files('lake','{name}',schema=>'{schema}')", marker),
                    marker=marker)
        ids = [(i * 65537) % 1048576 for i in range(total)]
        cases = {
            "selective": ("where cohort=3 and id between 1000 and 1499", [i for i in ids if i % 8 == 3 and 1000 <= i <= 1499]),
            "broad": ("", ids),
        }
        for rep in range(6 if args.cold_reads else 3):
            for name in (layouts if rep % 2 == 0 else reversed(layouts)):
                for case, (where, values) in cases.items():
                    sql = (f"select count(*) as rows, sum(id)::bigint as checksum, "
                           f"sum(length(payload))::bigint as chars from lake.{schema}.{name} {where}")
                    phase = f"{case}_{rep + 1}" if rep < 3 else f"cold_{case}_{rep - 2}"
                    marker = str(uuid.uuid4())
                    measure(name, phase, lambda: lake(sql, marker),
                            [{"rows": len(values), "checksum": sum(values), "chars": 32 * len(values)}],
                            marker=marker)


if __name__ == "__main__":
    main()
