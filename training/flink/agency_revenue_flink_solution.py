"""Optional exercise (solution) — the streaming job of notebook 05, on Flink.

Instructor only. Completed version of ``agency_revenue_flink_exercise.py``.

Run it locally, from the repository root (Databricks does not run Flink)::

    uv sync --extra flink
    uv run python training/flink/agency_revenue_flink_solution.py

Design notes:

- **The header line**: with ``csv.ignore-parse-errors``, a line that cannot be
  parsed becomes a row of NULLs instead of failing the job. The header is such
  a line, so TODO 1 drops the rows without a booking id.
- **COALESCE before SUM**: the same data-quality rule as in the batch job.
- **A changelog, not a table**: a ``GROUP BY`` without a window never "finishes"
  on a stream, so Flink emits every change of every total. ``-U`` retracts the
  previous value of a row and ``+U`` gives its new one. The result table is what
  you get by applying these changes in order, which is what ``final_table`` does.

Answers to the questions:

1. ``+I`` inserts a row, ``-U`` withdraws the previous version of a row and
   ``+U`` gives its new version. Each booking event changes one agency's total,
   so 99 events give about 200 changes for a final table of 3 rows. Spark's
   ``complete`` output mode hides this: it rewrites the whole result at each
   micro-batch. Its ``update`` mode is the closest to what Flink emits.
2. A file can only be appended to, and this result is made of updates. Flink
   refuses the plan before it starts ("doesn't support consuming update
   changes"). Either write to a sink that can update a row by key (a database
   through JDBC, ``upsert-kafka``), or make the result append-only by
   aggregating per time window with a watermark, so that each window is
   emitted once, when it is complete.
3. The source is a directory read once: when the files are consumed, the
   source ends and the job stops. A Kafka topic never ends, and neither does
   this directory with ``'source.monitor-interval'`` set, which makes Flink
   watch it for new files. ``job.stream_timeout_seconds`` then stops the run
   after a delay.
4. Nowhere here: no checkpointing is configured, so a second run reads every
   file again. In notebook 05 the Spark checkpoint kept the processed offsets
   and the running totals. Flink keeps the same two things in its state
   backend, saved by checkpoints (``execution.checkpointing.interval``) and
   restored from a checkpoint or a savepoint when the job restarts.
"""

import csv
import os
import sys
from collections import defaultdict
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from jobs import FlinkSessionMixin, JobSettings, JobStream  # noqa: E402

CONFIG_PATH = str(REPO_ROOT / "config" / "dev" / "training_flink.yaml")


class AgencyRevenueFlinkJob(FlinkSessionMixin, JobStream):
    """Running number of bookings and travel revenue per agency."""

    class Settings(JobSettings):
        source_path: str  # landing directory of booking CSV files

    # ── source — do not modify ────────────────────────────────────────────────
    def source(self):
        # A table over the landing directory. In streaming mode Flink reads it
        # as a stream of rows: one event per booking.
        self.table_env.execute_sql(f"""
            CREATE TEMPORARY TABLE booking_events (
                PK_TravelBooking INT, FK_date INT, FK_TravelAgency INT, FK_Employee INT,
                FK_HotelBooking INT, FK_Customer INT, AMT_Travel DOUBLE
            ) WITH (
                'connector' = 'filesystem',
                'path' = 'file://{os.path.abspath(self.settings.source_path)}',
                'format' = 'csv',
                'csv.ignore-parse-errors' = 'true'   -- a bad line becomes a row of NULLs
            )
        """)

    # ── transform ─────────────────────────────────────────────────────────────
    def transform(self):
        # ── TODO 1: clean the events ──────────────────────────────────────────
        clean_events = self.sql("""
            SELECT FK_TravelAgency          AS travel_agency_id,
                   COALESCE(AMT_Travel, 0)  AS travel_amt
            FROM booking_events
            WHERE PK_TravelBooking IS NOT NULL
        """)
        self.table_env.create_temporary_view("clean_events", clean_events)

        # ── TODO 2: running totals per agency ─────────────────────────────────
        self.stream_df = self.sql("""
            SELECT travel_agency_id,
                   COUNT(*)                    AS num_bookings,
                   ROUND(SUM(travel_amt), 2)   AS travel_revenue
            FROM clean_events
            GROUP BY travel_agency_id
        """)

    # ── sink — do not modify ──────────────────────────────────────────────────
    def sink(self):
        # Start the Flink job and send its changelog back to this program.
        return self.stream_df.execute()


# ── Helpers — do not modify ───────────────────────────────────────────────────


def read_changelog(job):
    """Every change the job emitted, in order: [(kind, row), ...]."""
    with job.handle.collect() as rows:
        return [(str(row.get_row_kind()), tuple(row)) for row in rows]


def final_table(changelog):
    """Apply the changes in order: what a table kept up to date by the job would hold."""
    table = {}
    for kind, row in changelog:
        if kind in ("+I", "+U"):
            table[row[0]] = row
        elif kind == "-D":
            table.pop(row[0], None)
    return table


def expected_table(source_path):
    """The same totals computed in plain Python, straight from the CSV files."""
    totals = defaultdict(lambda: [0, 0.0])
    for path in sorted(Path(source_path).glob("*.csv")):
        with path.open(newline="") as file:
            for booking in csv.DictReader(file):
                agency = totals[int(booking["FK_TravelAgency"])]
                agency[0] += 1
                agency[1] += float(booking["AMT_Travel"] or 0)
    return {agency: (agency, count, round(revenue, 2)) for agency, (count, revenue) in totals.items()}


def same_tables(actual, expected):
    if actual.keys() != expected.keys():
        return False
    return all(
        len(actual[key]) == 3
        and actual[key][1] == expected[key][1]
        and abs(actual[key][2] - expected[key][2]) < 0.005
        for key in expected
    )


def run_exercise(config=CONFIG_PATH):
    """Run the job, show its changelog and check the result. True when it is right."""
    job = AgencyRevenueFlinkJob(config)
    job.run()

    changelog = read_changelog(job)
    print(f"\nThe job emitted {len(changelog)} changes. The first ones:")
    for kind, row in changelog[:7]:
        print(f"  {kind}  {row}")

    actual = final_table(changelog)
    print(f"\nFinal table ({len(actual)} rows):")
    for key in sorted(actual, key=str)[:5]:
        print(f"  {actual[key]}")
    if len(actual) > 5:
        print(f"  ... and {len(actual) - 5} more")

    done = same_tables(actual, expected_table(job.settings.source_path))
    if done:
        print("\n✓  The running totals match the totals computed from the CSV files.")
    else:
        print("\n✗  Results differ — check your TODOs and run the script again.")
        print("   Expected columns: travel_agency_id, num_bookings, travel_revenue.")
    if job.run_id:
        print(f"\nMLflow run {job.run_id} (tags: engine=flink, mode=stream, flink_job_id).")
    return done


if __name__ == "__main__":
    os.chdir(REPO_ROOT)  # the config uses paths relative to the repository root
    run_exercise()
