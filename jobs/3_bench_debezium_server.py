"""
Benchmark: Debezium Server + Iceberg Sink pipeline.

Measures CDC throughput for the same CUD operations used in the Kafka pipeline benchmark:
- 50K UPDATEs (status → cancelled)
- 50K INSERTs (new customers)
- 10K DELETEs

Prerequisites:
- PostgreSQL with 100K rows in orders table
- Debezium Server running with Iceberg Sink (snapshot.mode=no_data)
- Replication slot 'debezium_ds' active and streaming

Usage: Run from host (not inside Spark container) since it monitors Debezium Server logs.
  python3 jobs/3_bench_debezium_server.py
"""

import subprocess
import time
import re
import sys


def psql(sql):
    subprocess.run(
        ["docker", "exec", "pg-iceberg-cdc-postgres-1",
         "psql", "-U", "postgres", "-c", sql],
        capture_output=True, text=True, check=True,
    )


def get_committed_count():
    result = subprocess.run(
        ["docker", "logs", "pg-iceberg-cdc-debezium-server-1", "--details"],
        capture_output=True, text=True,
    )
    logs = result.stdout + result.stderr
    total = 0
    for line in logs.splitlines():
        m = re.search(r"Committed (\d+) events to table!.*postgres_public_orders", line)
        if m:
            total += int(m.group(1))
    return total


def wait_for_committed(target, timeout=300):
    start = time.time()
    while time.time() - start < timeout:
        current = get_committed_count()
        if current >= target:
            return current
        time.sleep(1)
    return get_committed_count()


def main():
    already_committed = get_committed_count()
    target_events = 110_000
    print(f"Already committed: {already_committed} events")
    print(f"Target: {target_events} new CDC events (50K UPDATE + 50K INSERT + 10K DELETE)")

    print("\n--- CUD on PostgreSQL ---")
    t0 = time.time()
    psql("""
        UPDATE orders SET status = 'cancelled', updated_at = NOW()
        WHERE id <= 50000;
    """)
    psql("""
        INSERT INTO orders (customer_name, amount, status)
        SELECT 'NewCustomer_' || i,
               (random() * 10000)::numeric(10,2),
               'pending'
        FROM generate_series(1, 50000) AS i;
    """)
    psql("""
        DELETE FROM orders WHERE id > 90000 AND id <= 100000;
    """)
    t_cud = time.time()
    print(f"CUD completed: {t_cud - t0:.1f}s")

    print("\n--- Waiting for Debezium Server to process all events ---")
    final_target = already_committed + target_events
    final_count = wait_for_committed(final_target, timeout=300)
    t_cdc = time.time()
    new_events = final_count - already_committed
    print(f"CDC events committed: {new_events}")
    print(f"CDC Sink duration: {t_cdc - t_cud:.1f}s")
    if new_events > 0:
        print(f"CDC throughput: ~{new_events / (t_cdc - t_cud):,.0f} events/s")

    print("\n--- Summary ---")
    total = t_cdc - t0
    print(f"CUD on PostgreSQL: {t_cud - t0:.1f}s")
    print(f"CDC → Iceberg (direct upsert): {t_cdc - t_cud:.1f}s")
    print(f"Total: {total:.1f}s")
    print(f"\nNote: No separate merge step needed - Debezium Server writes directly to Iceberg with upsert")


if __name__ == "__main__":
    main()
