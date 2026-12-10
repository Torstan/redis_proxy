"""Exercise the benchmark's public CLI against a controlled RESP2 peer."""

import collections
import contextlib
import os
import queue
import select
import signal
import socket
import socketserver
import subprocess
import sys
import threading
import time
import unittest


COLUMNS = (
    "sec target_qps sent_qps total_qps fail_qps dropped_qps inflight "
    "avg_ms p50_ms p99_ms p999_ms max_ms"
).split()
# One nanosecond supplies enough permits to fill both 64-command batches.
FULL_BATCH_QPS = 10**12


def read_command(stream, line=None):
    if line is None:
        line = stream.readline()
    if not line:
        return None
    assert line.startswith(b"*"), line
    args = []
    for _ in range(int(line[1:])):
        length = stream.readline()
        assert length.startswith(b"$"), length
        args.append(stream.read(int(length[1:])))
        assert stream.read(2) == b"\r\n"
    return args


@contextlib.contextmanager
def serve(respond, read=read_command):
    errors = []
    lock = threading.Lock()

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                while True:
                    args = read(self.rfile)
                    if args is None:
                        return
                    with lock:
                        reply = respond(self, args)
                    self.wfile.write(reply)
            except ConnectionError:
                pass
            except Exception as exc:
                errors.append(exc)

    class Server(socketserver.ThreadingTCPServer):
        request_queue_size = 64

    with Server(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            yield str(server.server_address[1])
        finally:
            server.shutdown()
            thread.join()
    if errors:
        raise errors[0]


def invoke(port, command, *args):
    return subprocess.run(
        [BINARY, "--server", "127.0.0.1:" + port, "--command", command, *args],
        capture_output=True, text=True, timeout=12,
    )


def bulk(data):
    return b"$%d\r\n" % len(data) + data + b"\r\n"


class BenchmarkTest(unittest.TestCase):
    def report(self, proc, expected_plan=None):
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        lines = proc.stdout.splitlines()
        self.assertEqual(lines[0].split(), COLUMNS)
        self.assertTrue(lines[-1].startswith("summary "), lines[-1])
        totals = dict(item.split("=", 1) for item in lines[-1].split()[1:])
        totals = {key: int(value) for key, value in totals.items()}
        if expected_plan is not None:
            self.assertEqual(totals["planned"], expected_plan)
        self.assertEqual(totals["planned"], totals["success"] + totals["failed"] + totals["dropped"])
        rows = []
        for line in lines[1:-1]:
            fields = line.split()
            self.assertEqual(len(fields), len(COLUMNS), line)
            row = dict(zip(COLUMNS, fields))
            if float(row["total_qps"]) == 0:
                self.assertEqual([row[k] for k in COLUMNS[-5:]], ["-"] * 5)
            else:
                self.assertLessEqual(float(row["fail_qps"]), float(row["total_qps"]))
            rows.append(row)
        self.assertTrue(rows)
        self.assertEqual(int(rows[-1]["inflight"]), 0)
        return totals, rows

    def test_sends_ahead_and_times_individual_fifo_replies(self):
        wire = []

        def respond(conn, args):
            self.assertEqual(args[0], b"SET")
            wire.append(conn)
            n = len(wire)
            if n == 8:
                return b"+OK\r\n" * 7 + b"+O"
            if n == 9:
                return b"K\r\n"
            if n == 16:
                time.sleep(0.15)
                return b"+OK\r\n" * 5 + bulk(b"OK") + b"*2\r\n:1\r\n$1\r\nx\r\n-ERR injected\r\n"
            return b""

        with serve(respond) as port:
            proc = invoke(port, "SET", "--qps", str(FULL_BATCH_QPS), "--seconds", "2", "--clients", "1",
                          "--pipeline-len", "16", "--key-count", "16", "--timeout-ms", "850")
        totals, rows = self.report(proc, 16)
        self.assertEqual(len(wire), 16)
        self.assertEqual(len(set(wire)), 1)
        self.assertEqual(totals["sent"], len(wire))
        self.assertEqual(totals["failed"], 3)
        self.assertEqual(totals["reply_errors"], 3)
        self.assertEqual(totals["success"], len(wire) - 3)
        # The first half of a batch settles before the second half arrives.
        self.assertGreater(float(rows[0]["p99_ms"]) - float(rows[0]["p50_ms"]), 80)

    @unittest.skipUnless(sys.platform == "darwin", "macOS kqueue descriptor budget")
    def test_one_event_queue_per_worker(self):
        # Twelve clients, one kqueue and the three standard streams.
        with serve(lambda conn, args: b"+OK\r\n") as port:
            proc = subprocess.run(
                ["/bin/sh", "-c", 'ulimit -n 16 && exec "$@"', "sh", BINARY,
                 "--server", "127.0.0.1:" + port, "--command", "SET", "--qps", "12",
                 "--seconds", "1", "--threads", "1", "--clients", "12", "--key-count", "1"],
                capture_output=True, text=True, timeout=5,
            )
        totals, _ = self.report(proc)
        self.assertEqual(totals["success"], 1)

    def test_only_idle_connections_receive_new_batches(self):
        for depth, flags in ((1, []), (64, ["--pipeline-len", "64"])):
            with self.subTest(depth=depth):
                arrivals = queue.Queue()

                def respond(conn, args):
                    self.assertEqual(args[0], b"SET")
                    arrivals.put(conn)
                    return b""

                count = 2 * depth + 1
                with serve(respond) as port:
                    argv = [BINARY, "--server", "127.0.0.1:" + port, "--command", "SET",
                            "--qps", str(FULL_BATCH_QPS), "--clients", "2", "--seconds", "2",
                            "--key-count", str(count), "--timeout-ms", "1500", *flags]
                    with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
                        try:
                            batch = collections.Counter(arrivals.get(timeout=1) for _ in range(2 * depth))
                            self.assertEqual(sorted(batch.values()), [depth, depth])
                            slow, fast = batch
                            fast.wfile.write(b"+OK\r\n" * (depth - 1) + b"+O")
                            with self.assertRaises(queue.Empty):
                                arrivals.get(timeout=0.05)
                            fast.wfile.write(b"K\r\n")
                            self.assertIs(arrivals.get(timeout=1), fast)
                            fast.wfile.write(b"+OK\r\n")
                            slow.wfile.write(b"+OK\r\n" * depth)
                            out, err = proc.communicate(timeout=3)
                        finally:
                            if proc.poll() is None:
                                proc.kill()
                totals, _ = self.report(subprocess.CompletedProcess(argv, proc.returncode, out, err))
                self.assertEqual((totals["sent"], totals["success"]), (count, count))

    def test_timeout_reconnects_and_never_replays_old_keys(self):
        writes = collections.defaultdict(list)
        first = []

        def respond(conn, args):
            op, key, value = args
            self.assertEqual((op, len(key), value), (b"SET", 1, b""))
            if not first:
                first.append(conn)
            writes[conn].append(key)
            return b"" if conn is first[0] else b"+OK\r\n"

        with serve(respond) as port:
            proc = invoke(port, "SET", "--qps", str(FULL_BATCH_QPS), "--seconds", "2", "--clients", "1",
                          "--pipeline-len", "3", "--timeout-ms", "250", "--key-count", "6",
                          "--key-size", "1", "--value-size", "0")
        totals, rows = self.report(proc)
        first_keys, *later = writes.values()
        self.assertEqual(first_keys, [b"0", b"1", b"2"])
        self.assertTrue(later)
        measured = [key for batch in writes.values() for key in batch]
        self.assertEqual(len(measured), len(set(measured)))
        self.assertEqual(totals["sent"], len(measured))
        self.assertEqual(totals["failed"], len(first_keys))
        self.assertEqual(totals["timeouts"], 3)
        self.assertEqual(totals["disconnected"], 0)
        self.assertEqual(totals["success"], len(measured) - len(first_keys))
        self.assertGreater(totals["dropped"], 0)
        self.assertGreater(max(float(r["max_ms"]) for r in rows if r["max_ms"] != "-"), 200)

    def test_set_overwrites_once_and_get_samples_the_keyspace_with_replacement(self):
        keys = {str(i).encode(): b"preexisting" for i in range(10)}
        writes = collections.defaultdict(list)
        reading, reads = False, []

        def respond(conn, args):
            if reading:
                op, key = args
                self.assertEqual(op, b"GET")
                reads.append(key)
                return bulk(keys[key]) if key in keys else b"$-1\r\n"
            op, key, value = args
            self.assertEqual(op, b"SET")
            self.assertIn(key, keys)
            writes[conn].append(key)
            keys[key] = value
            return b"+OK\r\n"

        with serve(respond) as port:
            start = time.monotonic()
            proc = invoke(port, "SET", "--qps", "25", "--seconds", "6", "--threads", "3",
                          "--clients", "3", "--key-count", "10", "--key-size", "1", "--value-size", "256")
            self.assertLess(time.monotonic() - start, 3)
            reading = True
            get = invoke(port, "GET", "--qps", "4096", "--seconds", "1", "--clients", "1",
                         "--key-count", "127", "--key-size", "1", "--pipeline-len", "64")
        totals, _ = self.report(proc, 10)
        self.assertEqual((totals["sent"], totals["success"]), (10, 10))
        self.assertEqual(sorted(map(len, writes.values())), [3, 3, 4])
        for group in writes.values():
            self.assertTrue(all(int(a) + 1 == int(b) for a, b in zip(group, group[1:])))
        self.assertTrue(all(len(value) == 256 for value in keys.values()))
        self.assertGreater(len(set(keys.values())), 1)
        self.assertTrue(any(not value.isascii() for value in keys.values()))
        get_totals, _ = self.report(get, 4096)
        self.assertEqual(get_totals["success"], len(reads))
        self.assertTrue(keys.keys() <= set(reads) <= {bytes([i]) for i in range(127)})
        self.assertLess(len(set(reads[:127])), 127)
        # Each of the eight ranges should receive roughly one eighth of the draws.
        buckets = collections.Counter(key[0] // 16 for key in reads)
        for group in range(8):
            self.assertGreater(buckets[group], len(reads) // 16)
            self.assertLess(buckets[group], len(reads) // 4)
        # Picking only once per writev batch would produce runs of equal or adjacent keys.
        neighbors = sum(right[0] in (left[0], left[0] + 1) for left, right in zip(reads, reads[1:]))
        self.assertLess(neighbors, len(reads) // 8)

    def test_set_still_sends_every_id_after_local_drops(self):
        keys = []

        def respond(conn, args):
            op, key, value = args
            self.assertEqual((op, len(key), value), (b"SET", 16, b""))
            if not keys:
                time.sleep(0.2)  # Keep the only inflight slot full for several arrivals.
            keys.append(key)
            return b"+OK\r\n"

        with serve(respond) as port:
            proc = invoke(port, "SET", "--qps", "50", "--seconds", "3", "--clients", "1",
                          "--key-count", "17", "--value-size", "0")
        totals, _ = self.report(proc)
        self.assertEqual((totals["sent"], totals["success"], totals["failed"]), (17, 17, 0))
        self.assertGreater(totals["dropped"], 0)
        self.assertEqual(keys, [b"%016d" % i for i in range(17)])

    def test_set_counts_all_expired_arrivals_while_last_key_is_blocked(self):
        keys = []

        def respond(conn, args):
            op, key, value = args
            self.assertEqual((op, value), (b"SET", b""))
            if not keys:
                time.sleep(0.1)  # ~190 arrivals expire at 2000 QPS while key #2 waits.
            keys.append(key)
            return b"+OK\r\n"

        with serve(respond) as port:
            proc = invoke(port, "SET", "--qps", "2000", "--seconds", "2", "--clients", "1",
                          "--key-count", "2", "--value-size", "0")
        totals, _ = self.report(proc)
        self.assertEqual((totals["sent"], totals["success"], totals["failed"]), (2, 2, 0))
        self.assertEqual(keys, [b"%016d" % i for i in range(2)])
        self.assertGreaterEqual(totals["dropped"], 120)

    def test_unsolicited_reply_after_completed_batch_closes_connection(self):
        conns = []

        def respond(conn, args):
            self.assertEqual(args, [b"PING"])
            conns.append(conn)
            if len(conns) == 1:
                conn.wfile.write(b"+PONG\r\n")
                conn.wfile.flush()
                time.sleep(0.02)
                return b"+EXTRA\r\n"
            return b"+PONG\r\n"

        with serve(respond) as port:
            proc = invoke(port, "PING", "--qps", "10", "--seconds", "1", "--clients", "1",
                          "--timeout-ms", "500")
        totals, _ = self.report(proc)
        self.assertGreaterEqual(totals["success"], 2)
        self.assertGreaterEqual(len(set(conns)), 2)

    def test_get_only_reads_and_accepts_nil_empty_and_large_values(self):
        data = b"\x00\xff\r\n" * 32769
        # Split both CRLF delimiters of the first bulk reply across arrivals.
        # Its final LF shares a write with the next two complete replies.
        replies = collections.deque([b"$%d\r" % len(data), b"\n" + data + b"\r",
                                     b"\n$-1\r\n-ERR read denied\r\n", bulk(b""), b":1\r\n"] * 2)

        def respond(conn, args):
            self.assertEqual(args, [b"GET", b"00"])
            if not replies:
                return bulk(b"")
            time.sleep(0.01)  # Deliver the two delimiters across separate reads.
            return replies.popleft()

        with serve(respond) as port:
            proc = invoke(port, "GET", "--qps", str(FULL_BATCH_QPS), "--seconds", "1", "--clients", "1",
                          "--pipeline-len", "5", "--key-count", "1", "--key-size", "2", "--value-size", "3")
        totals, _ = self.report(proc, FULL_BATCH_QPS)
        self.assertFalse(replies)
        self.assertGreaterEqual(totals["sent"], 10)
        self.assertEqual((totals["success"], totals["failed"], totals["reply_errors"]), (totals["sent"] - 4, 4, 4))

    def test_first_window_has_no_samples_until_drain_times_out(self):
        keys = []

        def respond(conn, args):
            op, key, value = args
            self.assertEqual(op, b"SET")
            keys.append(key)
            return b""

        with serve(respond) as port:
            proc = invoke(port, "SET", "--qps", "8", "--seconds", "1", "--clients", "3",
                          "--key-count", "100", "--timeout-ms", "1300")
        totals, rows = self.report(proc, 8)
        self.assertEqual(len(set(keys)), 3)
        self.assertEqual(totals["sent"], 3)
        self.assertEqual(totals["failed"], 3)
        self.assertEqual(totals["dropped"], 5)
        self.assertEqual(float(rows[0]["total_qps"]), 0)
        self.assertEqual(int(rows[0]["inflight"]), 3)
        final = rows[-1]
        self.assertGreater(float(final["fail_qps"]), 0)
        self.assertEqual(final["total_qps"], final["fail_qps"])
        self.assertGreater(float(final["p999_ms"]), 1250)

    def test_last_global_permit_at_the_deadline(self):
        received = []

        def respond(conn, args):
            received.append(args)
            return b"+PONG\r\n"

        with serve(respond) as port:
            proc = invoke(port, "PING", "--qps", "1", "--seconds", "1", "--threads", "4", "--clients", "4")
        totals, _ = self.report(proc, 1)
        self.assertEqual(totals["success"], 1)
        self.assertEqual(received, [[b"PING"]])

    def test_disconnect_during_write_and_low_rate_shared_by_four_threads(self):
        interrupted = threading.Event()
        partial, completed = [], []
        size = 8 * 1024 * 1024

        def read(stream):
            line = stream.readline()
            # Close after a kilobyte so the already-started ID cannot be retried safely.
            if line == b"*3\r\n" and not interrupted.is_set():
                interrupted.set()
                op, key = read_command(stream, b"*2\r\n")
                self.assertEqual(op, b"SET")
                self.assertEqual(int(stream.readline()[1:]), size)
                self.assertEqual(len(stream.read(1024)), 1024)
                partial.append(key)
                return None
            return read_command(stream, line)

        def respond(conn, args):
            op, key, value = args
            self.assertEqual((op, len(value)), (b"SET", size))
            completed.append(key)
            return b"+OK\r\n"

        with serve(respond, read) as port:
            proc = invoke(port, "SET", "--qps", "3", "--seconds", "4", "--threads", "4",
                          "--clients", "4", "--pipeline-len", "2", "--timeout-ms", "1500",
                          "--key-count", "3", "--value-size", str(size))
        totals, _ = self.report(proc, 3)
        self.assertEqual(len(partial), 1)
        self.assertEqual(len(completed), 2)
        self.assertEqual(len(set(partial + completed)), 3)
        self.assertEqual(totals["failed"], 1)
        self.assertEqual(totals["disconnected"], 1)
        self.assertEqual(totals["success"], len(completed))
        self.assertIn(totals["sent"], (len(completed), len(completed) + 1))

    def test_invalid_workload_is_rejected(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.setblocking(False)
            port = str(listener.getsockname()[1])
            for option, value in (("--max-inflight", "1024"), ("--pipeline-len", "0"), ("--pipeline-len", "-1")):
                with self.subTest(option=option, value=value):
                    proc = invoke(port, "GET", "--qps", "1", option, value)
                    self.assertEqual(proc.returncode, 2)
                    self.assertIn("--pipeline-len", proc.stderr.splitlines()[0])
            for command, qps in (("UNSUPPORTED", "1"), ("PING", "0"), ("GET", "-1")):
                with self.subTest(command=command, qps=qps):
                    proc = invoke(port, command, "--qps", qps)
                    self.assertNotEqual(proc.returncode, 0)
                    with self.assertRaises(BlockingIOError):
                        conn, _ = listener.accept()
                        conn.close()

    def test_parallel_workers_report_live_and_drain_on_sigint(self):
        received = collections.Counter()

        def respond(conn, args):
            self.assertEqual(args, [b"PING"])
            received[conn] += 1
            return b"+PONG\r\n"

        with serve(respond) as port:
            argv = [BINARY, "--server", "127.0.0.1:" + port, "--command", "PING",
                    "--threads", "4", "--clients", "16", "--qps", "800", "--seconds", "4"]
            with subprocess.Popen(argv, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) as proc:
                # A regression in live reporting must also have a bounded test.
                watchdog = threading.Timer(8, proc.kill)
                watchdog.start()
                try:
                    header, first = proc.stdout.readline(), proc.stdout.readline()
                    proc.send_signal(signal.SIGINT)
                    rest, err = proc.communicate()
                finally:
                    watchdog.cancel()
                    watchdog.join()
        result = subprocess.CompletedProcess(argv, proc.returncode, header + first + rest, err)
        totals, rows = self.report(result)
        self.assertGreaterEqual(totals["planned"], 800)
        self.assertLess(totals["planned"], 3200)
        self.assertEqual(totals["failed"], 0)
        self.assertGreater(len(received), 1)
        self.assertLessEqual(len(received), 16)
        self.assertEqual(totals["sent"], sum(received.values()))
        self.assertEqual(totals["success"], totals["sent"])
        first = rows[0]
        self.assertEqual(float(first["sent_qps"]) - float(first["total_qps"]), int(first["inflight"]))

    def test_sigint_stops_admission_while_report_pipe_is_full(self):
        received = []
        past_first_report = threading.Event()

        def respond(conn, args):
            received.append(args)
            if len(received) == 25:
                past_first_report.set()
            return b"+PONG\r\n"

        read_fd, write_fd = os.pipe()
        with os.fdopen(read_fd, "rb") as reader, os.fdopen(write_fd, "wb") as writer, serve(respond) as port:
            with subprocess.Popen([BINARY, "--server", "127.0.0.1:" + port, "--command", "PING",
                                   "--qps", "20", "--threads", "2", "--clients", "2", "--seconds", "5"],
                                  stdout=writer, stderr=subprocess.PIPE) as proc:
                try:
                    self.assertTrue(select.select([reader], [], [], 3)[0], "benchmark header timed out")
                    self.assertTrue(reader.readline().startswith(b"sec "))
                    # Hold the reporter in its first flush while workers can still reach the peer.
                    os.set_blocking(write_fd, False)
                    filled = 0
                    for block in (b"x" * 4096, b"x"):
                        try:
                            while True:
                                filled += os.write(write_fd, block)
                        except BlockingIOError:
                            pass
                    os.set_blocking(write_fd, True)
                    self.assertTrue(past_first_report.wait(3))
                    proc.send_signal(signal.SIGINT)
                    time.sleep(0.15)
                    settled = len(received)
                    time.sleep(0.25)
                    self.assertEqual(len(received), settled)
                    self.assertEqual(len(reader.read(filled)), filled)
                    _, err = proc.communicate(timeout=3)
                    self.assertEqual(proc.returncode, 0, err)
                finally:
                    if proc.poll() is None:
                        proc.kill()

    def test_cmd_template_replaces_each_placeholder_and_accepts_equals_flags(self):
        received = []

        def respond(_conn, args):
            received.append(args)
            return b"+OK\r\n"

        with serve(respond) as port:
            proc = subprocess.run(
                [
                    BINARY,
                    "--server=127.0.0.1:" + port,
                    "--cmd=hmset __rand__int__ __rand_str__ __rand__int__ __rand_str__ __rand__int__ __rand_str__",
                    "--rand_int_count=10000",
                    "--rand_int_length=20",
                    "--rand_str_length=12",
                    "--qps=100",
                    "--clients=2",
                    "--seconds=1",
                ],
                capture_output=True, text=True, timeout=12,
            )
        totals, _ = self.report(proc)
        self.assertGreater(totals["success"], 20)
        self.assertEqual(totals["failed"], 0)
        self.assertEqual(totals["success"], len(received))
        distinct_triples = set()
        for args in received:
            self.assertEqual(len(args), 7)
            self.assertEqual(args[0], b"hmset")
            ints = []
            for idx in (1, 3, 5):
                self.assertEqual(len(args[idx]), 20)
                val = int(args[idx].decode("ascii"))
                self.assertGreaterEqual(val, 0)
                self.assertLess(val, 10000)
                ints.append(val)
            for idx in (2, 4, 6):
                self.assertEqual(len(args[idx]), 12)
            distinct_triples.add(tuple(ints))
        self.assertGreater(len(distinct_triples), 10)
        self.assertTrue(any(len(set(t)) > 1 for t in distinct_triples))

    def test_cmd_inline_ranges_embedded_placeholders_and_streaming_replies(self):
        received = []
        reply_cycle = [
            b"+OK\r\n",
            b":1\r\n",
            b"$-1\r\n",
            b"$5\r\nhello\r\n",
            b"*2\r\n$3\r\nfoo\r\n*1\r\n:42\r\n",
            b"-WRONGTYPE bad\r\n",
        ]

        def respond(conn, args):
            idx = len(received)
            received.append(args)
            reply = reply_cycle[idx % len(reply_cycle)]
            if idx % len(reply_cycle) == 4:
                # Deliver a nested array reply in two fragments to exercise streaming state.
                conn.wfile.write(reply[:7])
                conn.wfile.flush()
                return reply[7:]
            return reply

        with serve(respond) as port:
            proc = subprocess.run(
                [
                    BINARY,
                    "--server", "127.0.0.1:" + port,
                    "--cmd=HGET h:__rand__int:10__ __rand__int:100:50__",
                    "--rand_int_length=6",
                    "--qps=48",
                    "--clients=1",
                    "--pipeline-len=4",
                    "--seconds=1",
                ],
                capture_output=True, text=True, timeout=12,
            )
        totals, _ = self.report(proc)
        self.assertGreater(len(received), 12)
        expected_errors = sum(1 for i in range(len(received)) if i % len(reply_cycle) == 5)
        self.assertEqual(totals["reply_errors"], expected_errors)
        self.assertEqual(totals["timeouts"], 0)
        self.assertEqual(totals["disconnected"], 0)
        self.assertEqual(totals["success"] + totals["reply_errors"], len(received))
        for args in received:
            self.assertEqual(len(args), 3)
            self.assertEqual(args[0], b"HGET")
            self.assertTrue(args[1].startswith(b"h:"))
            self.assertEqual(len(args[1]), 8)
            k = int(args[1][2:].decode("ascii"))
            self.assertGreaterEqual(k, 0)
            self.assertLess(k, 10)
            self.assertEqual(len(args[2]), 6)
            f = int(args[2].decode("ascii"))
            self.assertGreaterEqual(f, 100)
            self.assertLess(f, 150)

    def test_cmd_rejects_invalid_templates_and_conflicting_flags(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            port = str(listener.getsockname()[1])
            bad_cases = [
                ["--command", "GET", "--cmd=GET k"],
                ["--cmd="],
                ["--cmd=GET __rand__int__", "--rand_int_count=0"],
                ["--cmd=GET __rand__int__", "--rand_int_length=0"],
                ["--cmd=GET __rand__int:10:0__"],
                ["--cmd=GET __rand__int:300__", "--rand_int_length=1"],
            ]
            for extra in bad_cases:
                with self.subTest(extra=extra):
                    proc = subprocess.run(
                        [BINARY, "--server", "127.0.0.1:" + port, "--qps", "1", *extra],
                        capture_output=True, text=True, timeout=12,
                    )
                    self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)


if __name__ == "__main__":
    BINARY = sys.argv.pop(1)
    unittest.main()
