"""python3 -m unittest"""
import math, random, unittest
import checker, groupsim, model, paper_numbers, reports


class Model(unittest.TestCase):
    def test_gamma_cdf_matches_known_values(self):
        self.assertAlmostEqual(model.gamma_cdf(1, 2), 1 - math.exp(-2), 12)
        self.assertAlmostEqual(model.gamma_cdf(0.5, 0.7), math.erf(math.sqrt(0.7)), 12)
        self.assertAlmostEqual(model.gamma_cdf(35, 40), 1 - sum(math.exp(-40) * 40**k / math.factorial(k) for k in range(35)), 10)

    def test_gamma_cdf_matches_sampling(self):
        rng = random.Random(3)
        n, s, c, limit = 140, 0.02, 2, 3.0
        share = sum(sum(rng.gammavariate(1 / c**2, s * c**2) for _ in range(n)) <= limit for _ in range(4000)) / 4000
        self.assertAlmostEqual(model.fits(n, s, c, limit), share, delta=0.03)

    def test_real_batch_limit(self):
        self.assertEqual(model.most_records(500, 100), 500)
        self.assertIn(model.most_records(500, 20000), (51, 52))
        self.assertEqual(model.most_records(500, 2_000_000), 1)

    def test_steady_case_flips_at_the_limit(self):
        k = dict(n=225, s=0.02, c=0, lam=25, limit=3.0, slack=lambda rng, rejoined: 0, r=0.1, observe=95)
        self.assertEqual(model.recovery_rate(1, backlog=149, **k), 1)
        self.assertEqual(model.recovery_rate(1, backlog=152, **k), 0)
        self.assertEqual(model.recovery_rate(1, backlog=5000, **{**k, "n": 140, "observe": 1000}), 1)

    def test_guard_recovers_after_a_slowdown(self):
        k = dict(n=500, s=0.06, c=0, lam=12.5, limit=3.0, slack=lambda rng, rejoined: 0, r=0.1, backlog=300, observe=125)
        self.assertEqual(model.recovery_rate(1, guard=0.7, **k), 1)
        self.assertEqual(model.recovery_rate(1, **k), 0)

    def test_missed_resets(self):
        k = dict(n=140, s=0.02, c=0, lam=40, limit=3.0, slack=lambda rng, rejoined: 0, r=0.1, backlog=500, observe=150)
        self.assertEqual(model.recovery_rate(1, **k), 1)
        self.assertEqual(model.recovery_rate(1, missed_resets=True, **{**k, "n": 70}), 1)

    def test_missed_resets_match_a_real_run(self):
        """batch-140-newer on Kafka 4.3.2: batches of 140, 140, 140, 93 were saved, then 140 was lost, and so on."""
        trace = []
        model.simulate(random.Random(1), n=140, s=0.02, c=0, lam=25, limit=3.0, slack=model.newer_slack(3.0, 0.5), r=0.01,
                       backlog=513, observe=60, missed_resets=True, trace=trace)
        self.assertEqual([(b[1], b[3]) for b in trace[:5]], [(140, True), (140, True), (140, True), (93, True), (140, False)])

    def test_newer_protocol_notices_on_heartbeats_after_a_rejoin(self):
        rng = random.Random(1)
        self.assertAlmostEqual(model.newer_slack(3.0, 0.5)(rng, True), 0)
        self.assertAlmostEqual(model.newer_slack(3.0, 5.0)(rng, True), 2.0)
        self.assertAlmostEqual(model.newer_slack(300, 5.0)(rng, True), 0)

    def test_late_saves_end_the_loop(self):
        k = dict(n=225, s=0.02, c=0, lam=25, limit=3.0, slack=lambda rng, rejoined: 0, r=0.1, backlog=200, observe=95)
        self.assertEqual(model.recovery_rate(1, **k), 0)
        self.assertEqual(model.recovery_rate(1, late_save_holds=True, **k), 1)

    def test_record_model_agrees_with_the_batch_model(self):
        k = dict(n=140, s=0.02, c=2, lam=40, limit=3.0, slack=model.classic_slack(0, 0.1), r=0.015, backlog=500, observe=150)
        by_record = sum(model.simulate_records(random.Random(i), **k)["recovered"] is not None for i in range(800)) / 800
        self.assertAlmostEqual(by_record, model.recovery_rate(3000, **k), delta=0.06)

    def test_records_slow_on_every_retry(self):
        """Without slack, a batch that fails once fails for ever, and a larger backlog is worse."""
        k = dict(n=130, s=0.02, c=1, lam=40, limit=3.0, slack=lambda rng, rejoined: 0, r=0.015, observe=600, fixed=True, stall=80)
        rate = lambda backlog: sum(model.simulate_records(random.Random(i), backlog=backlog, **k)["recovered"] is not None for i in range(150)) / 150
        self.assertGreater(rate(200), rate(600))
        self.assertGreater(rate(600), rate(1700))
        self.assertEqual(sum(model.simulate_records(random.Random(i), backlog=1700, **{**k, "guard": 0.7, "n": 500})["recovered"] is None for i in range(50)), 0)

    def test_full_batches_formula(self):
        self.assertAlmostEqual(model.full_batches(100, 100, 0.8), 1)
        self.assertAlmostEqual(model.full_batches(200, 100, 0.8), 6)
        n = model.batch_for_backlog(540, 0.02, 2, 0.8, 3.0)
        self.assertGreaterEqual(model.fits(n, 0.02, 2, 3.0) ** model.full_batches(540, n, 0.8), 0.99)
        self.assertLess(n, model.largest_safe_batch(0.02, 2, 0.8, 3.0))

    def test_slowdown_that_ends(self):
        k = dict(s=0.02, c=0, lam=25, limit=3.0, slack=lambda rng, rejoined: 0, r=0.015, backlog=0, observe=240, slow=3, slow_until=60)
        big, small = (model.simulate_records(random.Random(1), n=n, **k) for n in (135, 30))
        self.assertGreater(small["saved_while_slow"], 3 * big["saved_while_slow"])
        self.assertGreater(big["recovered"], small["recovered"])

    def test_group_of_three(self):
        k = dict(members=3, n=225, s=0.02, limit=3.0, slack=model.classic_slack(0, 0.1), r=0.015, observe=60, heartbeat=0.5)
        self.assertIsNotNone(model.simulate_group(random.Random(1), lam=20, freeze=37.5, **k))
        self.assertIsNotNone(model.simulate_group(random.Random(1), lam=40, freeze=2, **k))
        self.assertIsNone(model.simulate_group(random.Random(1), lam=40, freeze=15, **k))
        self.assertIsNotNone(model.simulate_group(random.Random(1), lam=40, freeze=15, guard=0.7, **k))

    def test_group_as_seen(self):
        """Corrected after the exploratory runs of group J: a stalled partition can go to a member that then holds only it, so some groups recover."""
        k = dict(members=3, n=225, s=0.02, lam=40, limit=3.0, slack=model.classic_slack(0, 0.1), r=0.015, observe=60, heartbeat=0.5, freeze=9.15)
        got = [sum(model.simulate_group(random.Random(i), as_seen=x, **k) is not None for i in range(60)) for x in (False, True)]
        self.assertEqual(got[0], 0)
        self.assertTrue(10 <= got[1] <= 30, got)

    def test_trend(self):
        z, p = paper_numbers.trend((58, 39, 9), (60, 60, 60))
        self.assertAlmostEqual(z, -9.09, 2)
        self.assertLess(p, 0.001)
        self.assertAlmostEqual(paper_numbers.trend((20, 20, 20), (60, 60, 60))[0], 0)

    def test_safe_batch(self):
        self.assertEqual(model.largest_safe_batch(0.02, 0, 0.8, 3.0), 149)
        self.assertLess(model.largest_safe_batch(0.02, 2, 0.8, 3.0), 149)

    def test_binomial_range(self):
        self.assertEqual(model.binomial_range(0, 30), (0, 0))
        self.assertEqual(model.binomial_range(1, 30), (30, 30))
        lo, hi = model.binomial_range(0.5, 30)
        self.assertEqual((lo, hi), (10, 20))


class Checker(unittest.TestCase):
    def test_paper_example(self):
        """Five-minute limit, 50% load: a ten-minute pause is the limit, and 0.6 s per record is where risk starts."""
        self.assertAlmostEqual(checker.check(300, 500, 0.7, 0, 0.5 / 0.7, startup=0)["survives_pause_s"], 600)
        self.assertEqual(checker.check(300, 500, 0.59, 0, 0.5 / 0.59)["verdict"], "safe")
        self.assertEqual(checker.check(300, 500, 0.61, 0, 0.5 / 0.61)["verdict"], "at risk")
        self.assertEqual(checker.check(300, 500, 1, 0, 2)["verdict"], "overloaded")

    def test_slow_records_that_stay_slow(self):
        """Group H: 112 records shrink a backlog on average, but can hold a batch that never fits."""
        k = dict(limit=3.0, s=0.02, c=2, lam=40, rejoin=0.015, startup=0.48)
        self.assertEqual(checker.check(n=112, **k)["verdict"], "safe")
        self.assertEqual(checker.check(n=112, backlog=538, **k)["verdict"], "depends")
        self.assertEqual(checker.check(n=75, backlog=538, **k)["verdict"], "safe")


class WholeGroup(unittest.TestCase):
    CASE = {**reports.DEFAULTS, "id": "test", "machine": "small", "consumers": 3, "partitions": 3, "rate_per_partition": 0.5 / 0.75, "start_gap_s": 0, "observe_s": 5400}

    def run_down(self, seconds, s=0.75, **more):
        case = {**self.CASE, **more, "disturbance": {"type": "down", "seconds": seconds}}
        return [reports.simulate(case, i, {"m": {"p1": s}}, {"small": [1.0]})["outcome"] for i in range(20)]

    def test_full_batch_over_the_limit_never_recovers(self):
        self.assertEqual(set(self.run_down(900)), {"stuck"})

    def test_full_batch_under_the_limit_recovers(self):
        self.assertEqual(set(self.run_down(900, s=0.55)), {"recovered"})
        self.assertEqual(set(self.run_down(900, poll_limit_ms=480000)), {"recovered"})
        self.assertEqual(set(self.run_down(900, guard_share=0.7)), {"recovered"})

    def test_first_consumer_alone_gets_every_partition(self):
        self.assertEqual(set(self.run_down(300)), {"recovered"})
        self.assertEqual(set(self.run_down(300, start_gap_s=10)), {"stuck"})

    def test_nothing_is_saved_twice_or_before_it_arrives(self):
        g = groupsim.Group(random.Random(1), partitions=6, lam=1.0, limit=300, session=10, slack=lambda r, x: 0, rejoin=0.1, heartbeat=3, n=500, time_of=lambda r, g, i: 0.4)
        first = [g.start() for _ in range(3)]
        g.at(200, lambda: g.kill(first[0]))
        g.at(400, lambda: g.start())
        g.run(1500)
        self.assertEqual(sum(g.saved), sum(b[2] for b in g.batches if b[4]))
        self.assertTrue(all(0 <= x for x in g.lag()))
        self.assertLess(sum(g.lag()), 100)

    def test_range_of_runs_that_agree(self):
        self.assertEqual(reports.expected(1.0, 10), [9, 10])
        self.assertEqual(reports.expected(0.02, 10), [0, 1])
        self.assertEqual(reports.expected(0.5, 10), [2, 8])


if __name__ == "__main__":
    unittest.main()
