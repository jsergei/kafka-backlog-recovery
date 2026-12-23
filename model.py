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


def full_batches(waiting, n, rho):
    """How many batches are full before a backlog is small enough for them not to be. Ignores that a batch never spans two fetches."""
    return max(0.0, 1 + (waiting - n) / (n * (1 - rho)))


def batch_for_backlog(waiting, s, c, rho, limit, chance=0.99):
    """Prediction 8: the largest batch that clears this backlog with the given chance when slow records are slow on every retry."""
    return next((n for n in range(math.floor(limit / s), 0, -1) if fits(n, s, c, limit) ** full_batches(waiting, n, rho) >= chance), 0)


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


def simulate_records(rng, *, n, s, c, lam, limit, slack, r, backlog, observe, fixed=False, stall=0.0, guard=0.0, missed_resets=False,
                     late_save_holds=False, slow=1.0, slow_until=None, keeps_polling=False, extra=0.0, call=0.0):
    """One run of one consumer, record by record. The rules are those of simulate(), plus:

    fixed: a record takes the same time on every retry, so a batch that is too slow stays too slow.
    stall: stuck once nothing was saved for this many seconds, as in RunCase.
    slow, slow_until: work takes `slow` times as long, up to that time (None: throughout). Recovery counts only after it.
    keeps_polling: the consumer polls while it works, so it is never removed.
    extra, call: seconds added to every batch, and to every record whatever the slowdown.

    Returns {"recovered": seconds or None, "saved_while_slow": records}.
    """
    shape, scale = (1 / c**2, s * c**2) if c else (0, 0)
    draw = (lambda: rng.gammavariate(shape, scale)) if c else (lambda: s)
    times = []                         # by record number, for fixed times
    t, done, progress_at, rejoined = 0.0, 0, 0.0, False
    held, ahead = None, False
    last_work, last_reset = 0.0, True
    slow_end = slow_until if slow_until is not None else 0.0
    saved_while_slow = 0
    arrived = lambda at: int(backlog + lam * at + 1e-9)
    while t < observe:
        if t >= slow_end and arrived(t) - done < max(lam, 1):
            return {"recovered": t, "saved_while_slow": saved_while_slow}
        if stall and t - progress_at > stall:
            break
        if held is None:
            held, ahead = arrived(t) - done, False
        if held < 1:                   # nothing there yet: wait for the next record
            t, held = max(t, (done + 1 - backlog) / lam), 1
        size, starts_fetch = min(n, held), ahead
        work, handled = 0.0, 0
        while handled < size and not (guard and work >= guard * limit):
            if fixed:
                while len(times) <= done + handled:
                    times.append(draw())
                one = times[done + handled]
            else:
                one = draw()
            work += one * (slow if slow_until is None or t + work < slow_until else 1) + call
            handled += 1
        held -= size
        ahead = False
        if held == 0:
            held, ahead = max(1, arrived(t) - done - size), True
        reset = not (missed_resets and starts_fetch and last_reset)
        in_time = keeps_polling or (0.0 if reset else last_work) + work <= limit + slack(rng, rejoined)
        t += work + extra + (0 if in_time else r)
        last_work, last_reset, rejoined = work, reset, not in_time
        if in_time or late_save_holds:
            if stall and t - progress_at > stall:
                break                  # the run was stopped before this save
            done += handled
            progress_at = t
            if t < slow_end:
                saved_while_slow = done
        if not in_time or handled < size:
            held = None
    return {"recovered": None, "saved_while_slow": saved_while_slow}


def simulate_group(rng, *, members, n, s, lam, limit, slack, r, freeze, observe, heartbeat, newer=False, missed_resets=False, guard=0.0, step=0.005, as_seen=False, stops=None, lock=0.0, noise=None):
    """Steady times, one partition per member. Member 0 stops polling at time 0 for `freeze` seconds; the others take
    over its partition once it is removed. Every member follows the rule of simulate(). lam is per partition.
    Returns seconds from the end of the freeze to recovery, or None.

    Older protocol: any change stops the whole group. Members hear of it at a heartbeat and join at their next poll();
    work restarts when the last one has joined. Newer protocol: only the partition that moves is interrupted, and
    members hear of it at a heartbeat.

    as_seen=False is the version behind predictions/three.json. as_seen=True was written after those runs and puts right
    two things their logs showed. (1) Any member can be the one that stops, so its partition can also go to a member that
    then holds only that one. The first version always gave it to a member with two. (2) Newer protocol: a member gives a
    partition up at its next poll(), after its batch is saved. The first version took it away in the middle of the batch.
    stops: with as_seen, the partition of the member that stops (None: drawn). Under the older protocol's range assignor
    it is also that member's place in the order of member ids.
    lock: instead of one member stopping, all work stands still from time 0 for this many seconds, as when a table is
    locked. Use it with freeze=0. noise(rng, member) then draws the time of a whole batch as a multiple of its mean.
    """
    M = range(members)
    done = [0.0] * members                          # saved records per partition
    owner = {p: p for p in M}                       # partition -> member that may use it
    if as_seen:
        stops = rng.randrange(members) if stops is None else stops  # the partition of the member that stops
        owner[0], owner[stops] = owner[stops], owner[0]
    usable = {p: 0.0 for p in M}                    # from this time on
    taking = {}                                     # newer protocol: partition -> (new member, time the old one lets go)
    inside = [True] * members
    state = ["frozen"] + ["idle"] * (members - 1)   # frozen, busy, idle, joining
    polled, ends, slacks = [0.0] * members, [0.0] * members, [slack(rng, False) for _ in M]
    batch = [{} for _ in M]
    held = [{} for _ in M]                          # member -> partition -> [records left in the fetch, came in advance]
    last_work, last_reset = [0.0] * members, [True] * members
    deadline_from = [0.0] * members                 # when the poll timer was last reset
    turn = [0] * members
    stopping, hears, restart_at = False, [0.0] * members, None
    if guard:
        n = min(n, math.ceil(guard * limit / s))
    t, next_look = 0.0, freeze + lock + 1

    def change():                                   # older protocol: a member came or went
        nonlocal stopping, restart_at
        if not stopping:
            for i in M:
                hears[i] = t + rng.uniform(0, heartbeat)
        stopping, restart_at = True, None

    def leave(i):
        inside[i] = False
        held[i] = {}
        if newer:
            for p in [p for p in M if owner[p] == i]:
                others = [j for j in M if inside[j]]
                owner[p] = min(others, key=lambda j: sum(o == j for o in owner.values())) if others else None
                usable[p] = t + rng.uniform(0, heartbeat)
            for p in [p for p, (j, _) in taking.items() if j == i]:
                del taking[p]
        else:
            for p in M:
                if owner[p] == i:
                    owner[p] = None
            change()

    def join(i):
        inside[i] = True
        if not newer:
            change()
            hears[i] = t
            return
        for p in M:
            if owner[p] is None:
                owner[p], usable[p] = i, t + r
        load = lambda j: sum(o == j for q, o in owner.items() if q not in taking) + sum(k == j for k, _ in taking.values())
        while load(i) == 0 and any(load(j) > 1 for j in M):
            most = max(M, key=load)
            p = next(q for q in M if owner[q] == most and q not in taking)
            taking[p] = (i, t + rng.uniform(0, heartbeat))

    while t < freeze + lock + observe:
        t += step
        for p, (j, at) in list(taking.items()):
            if t >= at and not (as_seen and owner[p] is not None and state[owner[p]] == "busy"):
                if owner[p] is not None:
                    batch[owner[p]].pop(p, None)    # what it had read of this partition is not saved
                    held[owner[p]].pop(p, None)
                owner[p], usable[p] = j, t + rng.uniform(0, heartbeat)
                del taking[p]
        for i in M:
            if inside[i] and state[i] in ("frozen", "busy") and t > deadline_from[i] + limit + slacks[i]:
                leave(i)
                batch[i] = {}
            if state[i] == "frozen" and t >= freeze:
                state[i] = "idle"
            if state[i] == "busy" and t >= ends[i]:
                for p, k in batch[i].items():
                    if owner[p] == i:
                        done[p] += k
                batch[i], state[i] = {}, "idle"
            if state[i] == "idle":
                if not inside[i]:
                    join(i)
                if stopping and t >= hears[i]:
                    state[i] = "joining"
                    held[i] = {}
                    continue
                if as_seen:
                    for p in [p for p, (_, at) in taking.items() if owner[p] == i and t >= at]:
                        held[i].pop(p, None)
                        owner[p], usable[p] = taking.pop(p)[0], t + rng.uniform(0, heartbeat)
                size, first = 0, None
                mine = [p for p in M if owner[p] == i and t >= usable[p]]
                turn[i] += 1
                for p in mine[turn[i] % len(mine):] + mine[:turn[i] % len(mine)] if mine else []:
                    waiting = int(lam * t - done[p])
                    h = held[i].get(p)
                    if h is None:
                        h = held[i][p] = [waiting, False]
                    k = min(n - size, h[0], waiting)
                    if h[0] < 1:
                        del held[i][p]
                    if k > 0:
                        first = h[1] if first is None else first
                        batch[i][p] = k
                        size += k
                        h[0] -= k
                        h[1] = False
                        if h[0] < 1:  # the next fetch leaves now and brings what is there, or the first record to arrive
                            held[i][p] = [max(1, waiting - k), True]
                    if guard and size >= n and p in held[i] and not held[i][p][1]:
                        del held[i][p]        # the guard rewinds, so what is left of this fetch is fetched again
                if size:
                    reset = not (missed_resets and first and last_reset[i])
                    if reset:
                        deadline_from[i] = t
                    last_reset[i], state[i], ends[i], slacks[i] = reset, "busy", max(t, lock) + size * s * (noise(rng, i) if noise else 1), slack(rng, False)
        if stopping and restart_at is None and any(inside) and all(state[i] == "joining" for i in M if inside[i]):
            restart_at = t + r
        if stopping and restart_at is not None and t >= restart_at:
            joined = [i for i in M if inside[i]]
            rng.shuffle(joined)
            each, more = divmod(members, len(joined))
            p = 0
            for rank, i in enumerate(joined):
                for _ in range(each + (rank < more)):
                    owner[p], usable[p] = i, t
                    p += 1
                state[i], last_reset[i] = "idle", True
            stopping, restart_at = False, None
        if t >= next_look:
            next_look += 1
            if sum(int(lam * t - d) for d in done) < max(lam * members, 1):
                return t - freeze - lock
    return None
