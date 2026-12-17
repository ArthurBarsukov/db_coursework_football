import threading
import unittest
from datetime import datetime, timezone

from command_service.circuit_breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def make(threshold=3, reset=10.0, events=None):
    clock = Clock()
    cb = CircuitBreaker("svc", failure_threshold=threshold, reset_timeout=reset, clock=clock,
                        wall=lambda: datetime(2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc),
                        on_change=(lambda n, o, s: events.append((n, o, s))) if events is not None else None)
    return cb, clock


class StateMachineTests(unittest.TestCase):
    def test_closed_until_threshold_then_open(self):
        cb, _ = make(threshold=3)
        for _ in range(2):
            self.assertTrue(cb.allow())
            cb.record_failure(ValueError("x"))
        self.assertEqual(cb.state, CLOSED)
        cb.record_failure(ValueError("x"))
        self.assertEqual(cb.state, OPEN)
        self.assertEqual(cb.opened_count, 1)

    def test_success_resets_consecutive_failures(self):
        cb, _ = make(threshold=3)
        cb.record_failure("a"); cb.record_failure("b")
        cb.record_success()
        cb.record_failure("c"); cb.record_failure("d")
        self.assertEqual(cb.state, CLOSED)                 # поспіль було лише 2
        self.assertEqual(cb.snapshot()["failures_total"], 4)

    def test_open_rejects_without_calling_and_counts_rejections(self):
        cb, _ = make(threshold=1)
        cb.record_failure("x")
        self.assertFalse(cb.allow())
        self.assertFalse(cb.allow())
        self.assertEqual(cb.rejected_count, 2)

    def test_half_open_allows_a_single_probe(self):
        cb, clock = make(threshold=1, reset=10)
        cb.record_failure("x")
        clock.now += 9.9
        self.assertFalse(cb.allow())
        clock.now += 0.2
        self.assertTrue(cb.allow())                        # пробний запит
        self.assertEqual(cb.state, HALF_OPEN)
        self.assertFalse(cb.allow())                       # решта чекає результату проби
        cb.record_success()
        self.assertEqual(cb.state, CLOSED)
        self.assertTrue(cb.allow())

    def test_failed_probe_reopens_for_a_full_pause(self):
        cb, clock = make(threshold=1, reset=10)
        cb.record_failure("x")
        clock.now += 11
        self.assertTrue(cb.allow())
        cb.record_failure("still down")
        self.assertEqual(cb.state, OPEN)
        self.assertEqual(cb.opened_count, 2)
        clock.now += 5
        self.assertFalse(cb.allow())                       # пауза почалась заново
        clock.now += 6
        self.assertTrue(cb.allow())

    def test_lost_probe_does_not_block_forever(self):
        cb, clock = make(threshold=1, reset=10)
        cb.record_failure("x")
        clock.now += 11
        self.assertTrue(cb.allow())                        # проба пішла, результат не повернувся
        self.assertFalse(cb.allow())
        clock.now += 11
        self.assertTrue(cb.allow())

    def test_snapshot_fields(self):
        cb, clock = make(threshold=1, reset=10)
        cb.record_success()
        cb.record_failure(ConnectionError("boom"))
        clock.now += 4
        snap = cb.snapshot()
        self.assertEqual((snap["state"], snap["last_error"], snap["retry_in_sec"]), (OPEN, "ConnectionError", 6.0))
        self.assertEqual(snap["last_error_at"], "2026-12-17T12:00:00+00:00")
        self.assertEqual((snap["failures_total"], snap["successes_total"], snap["consecutive_failures"]), (1, 1, 1))

    def test_listener_gets_every_transition_once(self):
        events = []
        cb, clock = make(threshold=2, reset=10, events=events)
        cb.record_failure("a"); cb.record_failure("b")
        clock.now += 11
        cb.allow()
        cb.record_success()
        self.assertEqual(events, [("svc", CLOSED, OPEN), ("svc", OPEN, HALF_OPEN), ("svc", HALF_OPEN, CLOSED)])

    def test_listener_errors_do_not_break_the_breaker(self):
        cb = CircuitBreaker("x", failure_threshold=1, on_change=lambda *a: 1 / 0)
        cb.record_failure("x")
        self.assertEqual(cb.state, OPEN)

    def test_reset_and_validation(self):
        cb, _ = make(threshold=1)
        cb.record_failure("x")
        cb.reset()
        self.assertEqual((cb.state, cb.failures_total, cb.opened_count), (CLOSED, 0, 0))
        with self.assertRaises(ValueError):
            CircuitBreaker("bad", failure_threshold=0)

    def test_thread_safety_counts_every_call(self):
        cb, _ = make(threshold=10 ** 9)
        def work():
            for _ in range(500):
                cb.allow(); cb.record_failure("x"); cb.record_success()
        threads = [threading.Thread(target=work) for _ in range(8)]
        [t.start() for t in threads]; [t.join() for t in threads]
        snap = cb.snapshot()
        self.assertEqual((snap["failures_total"], snap["successes_total"]), (4000, 4000))


if __name__ == "__main__":
    unittest.main()
