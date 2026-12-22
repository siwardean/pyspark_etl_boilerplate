"""Optional exercise — the streaming job of notebook 05, on Flink.

For those who have time and want to see a second engine. The training itself
stays on PySpark and Databricks; nothing later depends on this exercise.

Notebook 05 kept a running number of bookings and travel revenue per agency
with Spark Structured Streaming. Here you write the same job on Flink. The
class structure does not change: ``source()``, ``transform()``, ``sink()``,
and ``run()`` is still inherited. Only the mixin differs
(``FlinkSessionMixin`` gives ``self.table_env`` and ``self.sql()``).

Run it locally, from the repository root (Databricks does not run Flink).
You need Java 17 or 21::

    uv sync --extra flink
    uv run python training/flink/agency_revenue_flink_exercise.py

Your tasks: fill in the **2 TODOs** in ``transform()``, in Flink SQL. The
script runs as it is and ends with ✗; it ends with ✓ when your totals match
the ones computed from the CSV files.

Questions, once you have a ✓:

1. The job read 99 bookings and the final table has 3 rows. Why did it emit
   about 200 changes? What do ``+I``, ``-U`` and ``+U`` mean, and which Spark
   output mode did notebook 05 use instead?
2. ``jobs/examples/booking_stream_job.py`` writes its Flink result to CSV files
   with the ``filesystem`` connector. Why can this job not do the same? Name
   two ways out.
3. The job stops by itself. What makes this source bounded, and what would
   make it endless?
4. In notebook 05 a second run only read the new bookings. Where is "what was
   already processed" kept in this job?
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
        # Keep two columns, and only the real bookings:
        #   travel_agency_id = FK_TravelAgency
        #   travel_amt       = COALESCE( AMT_Travel, 0 )
        # The CSV header cannot be parsed as numbers, so it arrives as a row of
        # NULLs: drop the rows where PK_TravelBooking IS NULL.
        #
        clean_events = self.sql("SELECT * FROM booking_events")  # ← replace this query
        self.table_env.create_temporary_view("clean_events", clean_events)

        # ── TODO 2: running totals per agency ─────────────────────────────────
        # Group clean_events by travel_agency_id and select, in this order:
        #   travel_agency_id
        #   num_bookings   = COUNT(*)
        #   travel_revenue = ROUND( SUM(travel_amt), 2 )
        #
        self.stream_df = self.sql("SELECT * FROM clean_events")  # ← replace this query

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
