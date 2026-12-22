"""python3 -m unittest"""
import math, random, unittest
import checker, model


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


if __name__ == "__main__":
    unittest.main()
