"""Simulation of a whole consumer group on the older protocol with an eager assignor (Kafka's default range assignor), for the round built from public reports.

Any number of members and partitions, steady or drawn record times that may depend on how many members work at once, a kill of all members,
a spike on one partition, a rolling restart, new members, and new settings on the way. Same rules as model.simulate_group:
- a member that has not polled for the limit plus the detection slack is removed, and the batch it works on is lost;
- any change of the group stops everybody: members hear of it at a heartbeat, save what they have finished, and join at their next poll();
- after a new assignment it is chance which partition a member reads first, afterwards it takes them in turn;
- work starts again when the last one has joined; a killed member is noticed when its session times out.
"""
import collections, math


class Group:
    def __init__(self, rng, *, partitions, lam, limit, session, slack, rejoin, heartbeat, n, time_of, guard=0.0, order=None):
        self.rng, self.P, self.limit, self.session, self.slack, self.rejoin, self.heartbeat, self.n, self.time_of, self.guard = rng, partitions, limit, session, slack, rejoin, heartbeat, n, time_of, guard
        self.lam = lam if isinstance(lam, list) else [lam] * partitions
        self.extra = [0.0] * partitions               # records that did not come by the steady flow
        self.saved = [0] * partitions
        self.members, self.names = {}, 0
        self.t, self.stopping, self.restart_at = 0.0, False, None
        self.batches, self.removed, self.rebalances, self.lags = [], [], [], []
        self.todo = []                                # (time, function)
        self.first_wait = None                        # an empty group waits 3 s for more members (group.initial.rebalance.delay.ms), again after each new one

    def arrived(self, p, t=None): return int(self.lam[p] * (self.t if t is None else t) + self.extra[p] + 1e-9)
    def lag(self): return [self.arrived(p) - self.saved[p] for p in range(self.P)]
    def busy(self): return sum(m["state"] == "busy" for m in self.members.values())

    def start(self, **settings):
        self.names += 1
        self.members[self.names] = dict(state="out", inside=False, owns=[], held={}, batch={}, ends=0, deadline=math.inf, hears=math.inf, turn=0, wakes=self.t, alive=True, n=self.n, limit=self.limit, guard=self.guard, **settings)
        return self.names

    def kill(self, i, leaves=False):
        """leaves: a clean stop, which tells the group. Otherwise the group notices after the session timeout."""
        m = self.members[i]
        m.update(alive=False, state="dead", batch={}, deadline=math.inf, hears=math.inf)
        if m["inside"] and leaves: self.leave(i)
        elif m["inside"]: self.at(self.t + self.session, lambda: self.leave(i))
        else: del self.members[i]

    def stop(self, i, grace, then):
        """A clean stop: the member finishes its batch and leaves. After the grace period it is killed. then() is called when it is gone."""
        m = self.members[i]
        def gone(clean): self.kill(i, leaves=clean); then()
        if m["state"] != "busy": gone(True)
        elif m["ends"] <= self.t + grace: m["last"] = lambda: gone(True)
        else: self.at(self.t + grace, lambda: gone(False))

    def at(self, t, f): self.todo.append((t, f)); self.todo.sort(key=lambda x: x[0])

    def change(self):
        if not self.stopping:
            for m in self.members.values():
                m["hears"] = self.t + self.rng.uniform(0, self.heartbeat) if m["inside"] and m["alive"] else math.inf
                if m["state"] == "idle": m["wakes"] = min(m["wakes"], m["hears"])
        self.stopping, self.restart_at = True, None

    def leave(self, i):
        m = self.members.get(i)
        if not m or not m["inside"]: return
        m.update(inside=False, owns=[], held={}, hears=math.inf)
        if not m["alive"]: del self.members[i]
        self.change()

    def poll(self, i):
        m = self.members[i]
        if not m["inside"]:
            if not any(x["inside"] for x in self.members.values()) or self.t < (self.first_wait or 0): self.first_wait = self.t + 3
            m["inside"] = True; self.change(); m["hears"] = self.t
        if self.stopping and self.t >= m["hears"]:
            m.update(state="joining", held={}, deadline=math.inf); return
        mine = m["owns"]; m["turn"] += 1
        size, k0 = 0, m["turn"] % len(mine) if mine else 0
        batch = {}
        for p in mine[k0:] + mine[:k0]:
            waiting = self.arrived(p) - self.saved[p]
            h = m["held"].get(p)
            if h is None: h = waiting
            k = min(m["n"] - size, h, waiting)
            if k > 0:
                batch[p] = k; size += k
                left = h - k
                m["held"][p] = left if left > 0 else max(1, waiting - k)
            elif h < 1: m["held"].pop(p, None)
        if not size:
            due = [(self.arrived(p) + 1 - self.extra[p]) / self.lam[p] + 1e-6 for p in mine if self.lam[p]]   # the next record wakes it
            m.update(state="idle", deadline=math.inf, wakes=max(self.t + 1e-6, min([self.t + 1, m["hears"], *due]))); return
        work, cut = 0.0, False
        s = self.time_of(self.rng, self, i)
        if m["guard"]:
            most = max(1, math.ceil(m["guard"] * m["limit"] / s))
            if size > most:                          # the guard ends the batch and rewinds the rest
                cut, left = True, most
                for p in list(batch):
                    k = min(batch[p], left); left -= k
                    if k: batch[p] = k
                    else: del batch[p]
                size = most; m["held"] = {}
        m.update(state="busy", batch=batch, ends=self.t + size * s, deadline=self.t + m["limit"] + self.slack(self.rng, False), began=self.t, size=size)

    def finish(self, i):
        m = self.members[i]; ok = m["inside"]
        if ok:
            for p, k in m["batch"].items(): self.saved[p] += k
        self.batches.append((round(self.t, 1), i, m["size"], round(self.t - m["began"], 1), ok, tuple(sorted(m["batch"]))))
        m.update(batch={}, state="idle", wakes=self.t, deadline=math.inf)

    def run(self, until, stop=lambda g: False, look=10):
        next_look = self.t
        while self.t < until:
            times = [until, next_look] + [x[0] for x in self.todo[:1]] + ([self.restart_at] if self.restart_at else [])
            for m in self.members.values():
                if m["state"] == "busy": times += [m["ends"], m["deadline"]]
                elif m["state"] in ("idle", "out"): times.append(m["wakes"])
            self.t = max(self.t, min(times))
            while self.todo and self.todo[0][0] <= self.t: self.todo.pop(0)[1]()
            for i in list(self.members):
                m = self.members.get(i)
                if not m or not m["alive"]: continue
                if m["state"] == "busy" and self.t >= m["deadline"] and m["inside"] and m["ends"] > m["deadline"]:
                    self.removed.append((round(self.t, 1), i)); self.leave(i); m["deadline"] = math.inf
                if m["state"] == "busy" and self.t >= m["ends"]:
                    self.finish(i)
                    if "last" in m: m["last"](); continue
                if m["state"] in ("idle", "out") and self.t >= m["wakes"]: self.poll(i)
            inside = [i for i, m in self.members.items() if m["inside"]]
            if self.stopping and self.restart_at is None and inside and all(self.members[i]["state"] == "joining" for i in inside):
                self.restart_at = max(self.t, self.first_wait or 0) + self.rejoin
            if self.stopping and self.restart_at is not None and self.t >= self.restart_at:
                order = [i for i in inside if self.members[i]["state"] == "joining"]; self.rng.shuffle(order)
                each, more = divmod(self.P, len(order)); p = 0
                for rank, i in enumerate(order):
                    k = each + (rank < more)
                    self.members[i].update(owns=list(range(p, p + k)), turn=self.rng.randrange(1000), state="idle", wakes=self.t, hears=math.inf, held={}); p += k
                self.stopping, self.restart_at = False, None
                self.rebalances.append(round(self.t, 1))
            if self.t >= next_look:
                next_look += look; self.lags.append((round(self.t), sum(self.lag())))
                if stop(self): return
