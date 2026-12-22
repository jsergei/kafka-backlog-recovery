"""Prediction model for backlog loops in a Kafka consumer group. Standard library only.

One consumer takes batches. A batch that finishes within the poll limit plus the detection slack is saved.
One that does not is lost, and its records come back after the consumer has rejoined.

Symbols follow the paper: I poll limit, delta detection slack, s mean seconds per record, c spread (standard
deviation / mean), lam records arriving per second, rho = lam * s, n most records in one batch, r rejoin time.
"""
import math, random
from statistics import NormalDist

BATCH_OVERHEAD = 70  # bytes around one record sent on its own: 61 for the batch header, the rest for the record's own fields


def gamma_cdf(shape, x):
    """Chance that a gamma variable with this shape and scale 1 is at most x."""
    if x <= 0:
        return 0.0
    front = math.exp(shape * math.log(x) - x - math.lgamma(shape))
    if x < shape + 1:  # series
        term = total = 1 / shape
        k = shape
        while abs(term) > abs(total) * 1e-14:
            k += 1
            term *= x / k
            total += term
        return min(1.0, total * front)
    tiny, b = 1e-300, x + 1 - shape  # continued fraction (Lentz)
    c, d = 1 / tiny, 1 / b
    h = d
    for i in range(1, 100000):
        an = -i * (i - shape)
        b += 2
        d = 1 / (an * d + b or tiny)
        c = b + an / c or tiny
        h *= d * c
        if abs(d * c - 1) < 1e-14:
            break
    return max(0.0, 1 - front * h)


def most_records(max_poll_records, record_bytes, fetch_bytes=1048576):
    """The real batch limit: the setting, or what one fetch from one partition can hold."""
    return max(1, min(max_poll_records, fetch_bytes // (record_bytes + BATCH_OVERHEAD)))


def fits(n, s, c, limit):
    """p: the chance that n records finish within the limit."""
    if c == 0:
        return 1.0 if n * s <= limit else 0.0
    return gamma_cdf(n / c**2, limit / (s * c**2))


def at_risk(n, s, limit):
    """Prediction 1, steady times: can a full batch ever be too slow?"""
    return n * s > limit


def longest_pause(limit, s, lam, startup=0.0):
    """Prediction 2, steady times: the longest pause an at-risk group survives."""
    return limit / (lam * s) - startup


def shrinks(p, rho, n, s, r):
    """Prediction 3: does a backlog shrink on average while every batch is full?"""
    return p > rho * (1 + (1 - p) * r / (n * s))


def largest_safe_batch(s, c, rho, limit):
    """Prediction 4: the largest n with n s (1 + z c / sqrt(n)) < limit, z the normal value at load rho."""
    z = NormalDist().inv_cdf(rho) if 0 < rho < 1 else 0
    a, b = s, s * z * c  # a m^2 + b m = limit, m = sqrt(n)
    m = (-b + math.sqrt(b * b + 4 * a * limit)) / (2 * a)
    n = max(0, math.floor(m * m))
    while n > 0 and n * s * (1 + z * c / math.sqrt(n)) >= limit:
        n -= 1
    return n


def simulate(rng, *, n, s, c, lam, limit, slack, r, backlog, observe, guard=0.0, missed_resets=False, late_save_holds=False, trace=None):
    """One run. slack(rng, rejoined) draws the detection slack; rejoined is true for the first batch after a removal.
    Returns seconds to recover, or None if stuck.

    The consumer holds one fetch at a time and asks for the next when it hands out the last record of the current
    one. Batches never span two fetches, so the last batch of a fetch is often smaller than n.

    missed_resets models KAFKA-21808 (newer protocol, Kafka 4.2.0 to 4.4.0): a poll() that starts on a fetch which
    arrived in advance does not reset the poll timer, unless the poll() before it also failed to. The batch then
    shares one poll limit with the batch before it.

    late_save_holds: the consumer is still removed, but its save afterwards is accepted. That happens on the newer
    protocol to a consumer alone in its group, if it names the offsets or has a rebalance listener.
    """
    waiting, t, rejoined = int(backlog), 0.0, False
    arrived = float(int(backlog))      # all records ever sent
    done = 0                           # saved records
    held, ahead = None, False          # records left in the current fetch (None: must fetch); whether it came in advance
    last_work, last_reset = 0.0, True
    while t < observe:
        if held is None:
            held, ahead = waiting, False
        starts_fetch = ahead
        size = min(n, held)
        if size < 1:
            return t
        if guard:
            work = handled = 0
            while handled < size and work < guard * limit:
                work += s if c == 0 else rng.gammavariate(1 / c**2, s * c**2)
                handled += 1
        else:
            handled = size
            work = size * s if c == 0 else rng.gammavariate(size / c**2, s * c**2)
        held -= size
        ahead = False
        if held == 0:  # the next fetch leaves now and brings what is there, or the first record to arrive
            held, ahead = max(1, int(arrived) - done - size), True
        reset = not (missed_resets and starts_fetch and last_reset)
        in_time = (0.0 if reset else last_work) + work <= limit + slack(rng, rejoined)
        saved = in_time or late_save_holds
        if trace is not None:
            trace.append((round(t, 2), size, round(work, 2), saved))
        t += work + (0 if in_time else r)
        arrived += lam * (work + (0 if in_time else r))
        last_work, last_reset, rejoined = work, reset, not in_time
        if saved:
            done += handled
        if not in_time or handled < size:
            held = None  # rejoined, or rewound by the guard: fetch again from the saved position
        waiting = int(arrived) - done
        if waiting < max(lam, 1):
            return t
    return None


def recovery_rate(runs=2000, seed=1, **k):
    rng = random.Random(seed)
    return sum(simulate(rng, **k) is not None for _ in range(runs)) / runs


def classic_slack(low, high):
    """Older protocol: a background thread looks at the poll timer about every retry.backoff.ms (100 ms)."""
    return lambda rng, rejoined: rng.uniform(low, high)


def newer_slack(limit, heartbeat):
    """Newer protocol: the poll timer is looked at when a heartbeat is due. Heartbeats count from the moment of
    joining, so the first batch after a rejoin is caught at the first whole number of heartbeats past the limit."""
    grid = math.ceil(limit / heartbeat - 1e-9) * heartbeat - limit
    return lambda rng, rejoined: grid if rejoined else rng.uniform(0, heartbeat)


def binomial_range(p, n, level=0.95):
    """The counts out of n that hold the middle `level` of the binomial distribution with chance p."""
    def cdf(k):
        return sum(math.comb(n, i) * p**i * (1 - p) ** (n - i) for i in range(k + 1))
    tail = (1 - level) / 2
    low = next(k for k in range(n + 1) if cdf(k) > tail)
    high = next(k for k in range(n + 1) if cdf(k) >= 1 - tail - 1e-12)
    return low, high
