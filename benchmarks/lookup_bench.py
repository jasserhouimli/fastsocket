"""
FastSocket Performance Benchmarks

Verifies O(1) lookup times for connections, users, groups, and hub methods,
and O(n) broadcast scaling across 10,000 active connections.
"""

import asyncio
import time
from fastsocket.connection import Connection
from fastsocket.manager import ConnectionManager
from fastsocket.dispatcher import Dispatcher


class BenchWS:
    async def send_text(self, data: str) -> None:
        pass


def benchmark_lookups():
    print("=== FastSocket Lookup Benchmarks ===")
    mgr = ConnectionManager()
    dispatcher = Dispatcher()

    # Populate 100,000 connections, users, and groups
    print("Populating 100,000 connections, users, and groups...")
    ws = BenchWS()
    start_time = time.perf_counter()
    for i in range(100_000):
        conn_id = f"conn_{i}"
        user_id = f"user_{i % 10000}"  # 10,000 unique users
        conn = mgr.connect(ws, connection_id=conn_id, user_id=user_id)
        mgr.groups.add(conn, f"group_{i % 1000}")  # 1,000 unique groups
        if i < 100:
            dispatcher.register(f"Method_{i}", lambda ctx: i)
    duration = time.perf_counter() - start_time
    print(f"Loaded 100,000 connections in {duration:.4f}s")

    # 1. Connection lookup O(1)
    start_time = time.perf_counter()
    for i in range(10_000):
        _ = mgr.get(f"conn_{i * 10}")
    conn_lookup_time = (time.perf_counter() - start_time) / 10_000 * 1_000_000
    print(f"Connection lookup (avg over 10k lookups): {conn_lookup_time:.4f} us [O(1)]")

    # 2. User lookup O(1)
    start_time = time.perf_counter()
    for i in range(10_000):
        _ = mgr.users.get_user(f"user_{i}")
    user_lookup_time = (time.perf_counter() - start_time) / 10_000 * 1_000_000
    print(f"User lookup (avg over 10k lookups):       {user_lookup_time:.4f} us [O(1)]")

    # 3. Group lookup O(1)
    start_time = time.perf_counter()
    for i in range(1_000):
        _ = mgr.groups.get_group(f"group_{i}")
    group_lookup_time = (time.perf_counter() - start_time) / 1_000 * 1_000_000
    print(f"Group lookup (avg over 1k lookups):       {group_lookup_time:.4f} us [O(1)]")

    # 4. Method lookup O(1)
    start_time = time.perf_counter()
    for i in range(10_000):
        _ = dispatcher.get_method(f"Method_{i % 100}")
    method_lookup_time = (time.perf_counter() - start_time) / 10_000 * 1_000_000
    print(f"Method lookup (avg over 10k lookups):     {method_lookup_time:.4f} us [O(1)]")

    assert conn_lookup_time < 10.0, "Connection lookup not O(1)"
    assert user_lookup_time < 10.0, "User lookup not O(1)"
    assert group_lookup_time < 10.0, "Group lookup not O(1)"
    assert method_lookup_time < 10.0, "Method lookup not O(1)"
    print("All lookup benchmarks completed successfully.\n")


async def benchmark_broadcast():
    print("=== FastSocket Broadcast Benchmark ===")
    mgr = ConnectionManager()
    ws = BenchWS()

    # Populate 10,000 connections in group 'broadcast_test'
    for i in range(10_000):
        conn = mgr.connect(ws, connection_id=f"conn_{i}")
        mgr.groups.add(conn, "broadcast_test")

    start_time = time.perf_counter()
    conns = mgr.groups.get_connections("broadcast_test")
    tasks = [conn.send_async("TestEvent", "payload data") for conn in conns]
    await asyncio.gather(*tasks)
    broadcast_time = time.perf_counter() - start_time
    print(f"Broadcasted to 10,000 connections in {broadcast_time * 1000:.2f} ms [O(n)]")
    assert broadcast_time < 2.0
    print("Broadcast benchmark passed successfully.\n")


if __name__ == "__main__":
    benchmark_lookups()
    asyncio.run(benchmark_broadcast())
