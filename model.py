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


def simulate(rng, *, n, s, c, lam, limit, slack, r, backlog, observe, guard=0.0, missed_resets=False):
    """One run. slack is a function that draws the detection slack. Returns seconds to recover, or None if stuck.

    missed_resets models KAFKA-21808 (newer protocol, Kafka 4.2.0 to 4.4.0): when records are still buffered from
    the last fetch, every second poll() fails to reset the poll timer, so two batches share one poll limit.
    """
    waiting, t, carried = float(backlog), 0.0, 0.0
    while t < observe:
        size = int(min(n, waiting))
        if size < 1:
            return t
        if guard:
            work = done = 0
            while done < size and work < guard * limit:
                work += s if c == 0 else rng.gammavariate(1 / c**2, s * c**2)
                done += 1
            size = done
        else:
            work = size * s if c == 0 else rng.gammavariate(size / c**2, s * c**2)
        saved = carried + work <= limit + slack(rng)
        carried = work if missed_resets and saved and not carried and waiting > size else 0.0
        spent = work + (0 if saved else r)
        t += spent
        waiting += lam * spent - (size if saved else 0)
        if waiting < max(lam, 1):
            return t
    return None


def recovery_rate(runs=2000, seed=1, **k):
    rng = random.Random(seed)
    return sum(simulate(rng, **k) is not None for _ in range(runs)) / runs


def uniform(low, high):
    return lambda rng: rng.uniform(low, high)


def binomial_range(p, n, level=0.95):
    """The counts out of n that hold the middle `level` of the binomial distribution with chance p."""
    def cdf(k):
        return sum(math.comb(n, i) * p**i * (1 - p) ** (n - i) for i in range(k + 1))
    tail = (1 - level) / 2
    low = next(k for k in range(n + 1) if cdf(k) > tail)
    high = next(k for k in range(n + 1) if cdf(k) >= 1 - tail - 1e-12)
    return low, high
