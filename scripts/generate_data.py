"""Simulate raw product event logs for Lumen, a fictional visual discovery app.

People open the app, scroll a feed of idea cards (impressions), open some (clicks), save some to
boards (saves), hide some, search and follow other people. Three experiments run in the window.

The data is generated on purpose with the problems real event logging has, so the pipeline has
something to catch:

  * Client retries: about 1.5% of events arrive twice with the same event_id.
  * Late data: some mobile sessions upload 1 to 3 days late, so an event lands in a later
    ingest_date partition than the day it happened.
  * Broken clocks: a few client timestamps are 0 or years in the future.
  * A logging bug: Android 9.4.0 (Oct 28 to 30) sent save events without item_id.
  * A typo: one web build sent "impresion" instead of "impression" on Nov 3.
  * Missing user_id on a handful of events.
  * Scraper bots that generate thousands of impressions a day.
  * Experiment home_feed_ranker_v2 has a real effect on saves, with a novelty bump that fades.
  * Experiment search_autocomplete_v3 has a logging bug: some Android treatment users crash before
    their exposure is logged, which causes a sample ratio mismatch.
  * Experiment aa_holdout_check is an A/A test: nothing should differ.
  * A few users are logged in both variants of home_feed_ranker_v2.

Output (Hive-style partitions, like a data lake):
    data/outbox/events/ingest_date=YYYY-MM-DD/events.parquet   (each day's logs, ready to land)
    data/raw/users/users.parquet                                (user profile export)
With --land-all, every partition is also copied into data/raw/events/ (what dbt reads).
"""
import argparse
import datetime as dt
import os
import shutil
import tempfile
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
START = dt.date(2026, 10, 1)
END = dt.date(2026, 11, 11)
EPOCH = dt.datetime(1970, 1, 1)

COUNTRIES = ["US", "BR", "GB", "DE", "MX", "FR", "IN", "CA", "JP", "AU"]
COUNTRY_P = [0.42, 0.12, 0.08, 0.07, 0.07, 0.06, 0.06, 0.05, 0.04, 0.03]
PLATFORMS = ["ios", "android", "web"]
PLATFORM_P = [0.42, 0.38, 0.20]
SURFACES = np.array(["home_feed", "search", "closeup"])
SURFACE_P = [0.75, 0.20, 0.05]

E1 = ("home_feed_ranker_v2", dt.date(2026, 10, 15))
E2 = ("search_autocomplete_v3", dt.date(2026, 10, 22))
E3 = ("aa_holdout_check", dt.date(2026, 10, 15))

ANDROID_BUG_DAYS = (dt.date(2026, 10, 28), dt.date(2026, 10, 30))
WEB_TYPO_DAY = dt.date(2026, 11, 3)


def s(arr):
    """numpy -> arrow string array."""
    return pc.cast(pa.array(arr), pa.string())


def join(*parts):
    return pc.binary_join_element_wise(*parts, "")


class Users:
    def __init__(self, n, rng):
        n_bots = max(3, n // 2000)
        self.n = n
        self.ids = np.array([f"u{i:07d}" for i in range(1, n + 1)])
        self.country = rng.choice(COUNTRIES, n, p=COUNTRY_P)
        self.platform = rng.choice(PLATFORMS, n, p=PLATFORM_P)
        days = (END - START).days + 1
        is_new = rng.random(n) < 0.25
        self.signup_day = np.where(is_new, rng.integers(0, days, n), -1)          # -1 = before the window
        old_signup = np.array([START - dt.timedelta(days=int(x)) for x in rng.integers(1, 900, n)])
        self.signup_date = np.where(
            is_new, np.array([START + dt.timedelta(days=int(x)) for x in np.maximum(self.signup_day, 0)]), old_signup
        )
        self.p_active = rng.beta(2, 4, n)
        self.sess_lam = rng.gamma(2.0, 0.4, n)
        self.imp_mult = rng.lognormal(0, 0.35, n)
        self.click_mult = rng.lognormal(0, 0.3, n)
        self.save_mult = rng.lognormal(0, 0.5, n)
        self.search_mult = rng.lognormal(0, 0.6, n)
        self.is_bot = np.zeros(n, bool)
        self.is_bot[rng.choice(n, n_bots, replace=False)] = True
        self.p_active[self.is_bot] = 1.0
        # Android users that took the 9.4.0 release on Oct 28.
        self.on_940 = (self.platform == "android") & (rng.random(n) < 0.7)
        # Experiment assignment (hash-like, fixed per user).
        self.e1_treat = rng.random(n) < 0.5
        self.e2_treat = rng.random(n) < 0.5
        self.e3_treat = rng.random(n) < 0.5
        # Android treatment users of search_autocomplete_v3 whose app crashes before the exposure is
        # logged. Low-engagement devices crash more, so the missing users are not random.
        crash_p = np.where(self.p_active < np.median(self.p_active), 0.30, 0.10)
        self.e2_crash = (self.platform == "android") & self.e2_treat & (rng.random(n) < crash_p)
        # Users the assignment service logged in both variants of home_feed_ranker_v2.
        self.e1_flip = rng.random(n) < 0.003
        self.e1_exposed = np.full(n, -1)
        self.e2_exposed = np.full(n, -1)
        self.e3_exposed = np.full(n, -1)

    def table(self):
        return pa.table({
            "user_id": self.ids,
            "signup_date": pa.array(self.signup_date, pa.date32()),
            "country": self.country,
            "primary_platform": self.platform,
        })


def app_version(users, idx, day):
    plat = users.platform[idx]
    v = np.where(plat == "ios", "17.2.1", np.where(plat == "web", "web-2026.10", "9.3.2"))
    if ANDROID_BUG_DAYS[0] <= day <= ANDROID_BUG_DAYS[1]:
        v = np.where(users.on_940[idx], "9.4.0", v)
    elif day > ANDROID_BUG_DAYS[1]:
        v = np.where(users.on_940[idx], "9.4.1", v)
    return v


def simulate_day(users, d_idx, day, rng, counter):
    """Return an arrow table with every event that HAPPENED on `day` (before late delivery)."""
    n = users.n
    signed_up = users.signup_day <= d_idx
    active = signed_up & (rng.random(n) < users.p_active)
    idx = np.nonzero(active)[0]
    k = len(idx)
    bot = users.is_bot[idx]

    sessions = 1 + rng.poisson(users.sess_lam[idx])
    sessions[bot] = 40
    impressions = rng.poisson(sessions * 22 * users.imp_mult[idx])
    impressions[bot] = rng.poisson(3000, bot.sum())

    # Experiment exposure state (first exposure decides entry).
    def expose(exposed, start, eligible_today):
        if day >= start:
            new = (exposed[idx] < 0) & eligible_today
            exposed[idx[new]] = d_idx
        return (exposed[idx] >= 0) & (exposed[idx] <= d_idx)

    e1_on = expose(users.e1_exposed, E1[1], np.ones(k, bool))
    e3_on = expose(users.e3_exposed, E3[1], np.ones(k, bool))

    # home_feed_ranker_v2: saves up 4%, plus a novelty bump that fades over about a week.
    days_in = d_idx - users.e1_exposed[idx]
    e1_t = e1_on & users.e1_treat[idx]
    save_lift = np.where(e1_t, 1.04 + 0.08 * np.exp(-days_in / 3.0), 1.0)
    hide_lift = np.where(e1_t, 1.03, 1.0)

    clicks = rng.binomial(impressions, np.minimum(0.055 * users.click_mult[idx], 0.5))
    saves = rng.binomial(impressions, np.minimum(0.028 * users.save_mult[idx] * save_lift, 0.5))
    hides = rng.binomial(impressions, 0.004 * hide_lift)
    saves[bot] = 0
    clicks[bot] = 0
    hides[bot] = 0

    # search_autocomplete_v3: treatment searches 5% more once the feature is live.
    search_lam = sessions * 0.7 * users.search_mult[idx]
    if day >= E2[1]:
        search_lam = np.where(users.e2_treat[idx], search_lam * 1.05, search_lam)
    searches = rng.poisson(search_lam)
    searches[bot] = 0
    e2_on = expose(users.e2_exposed, E2[1], searches > 0)
    follows = rng.binomial(clicks, 0.03)

    # Exposure events: logged on every active day after the first exposure (on the search surface,
    # only on days with a search). The crashing Android clients never log the search exposure.
    exp1 = e1_on.astype(int)
    exp3 = e3_on.astype(int)
    exp2 = (e2_on & (searches > 0) & ~users.e2_crash[idx]).astype(int)
    flip = e1_on & users.e1_flip[idx] & (days_in >= 2) & (rng.random(k) < 0.5)

    # --- Sessions and timestamps -------------------------------------------------------------
    sess_off = np.concatenate([[0], np.cumsum(sessions)[:-1]])
    S = sessions.sum()
    sess_start = np.sort(rng.uniform(0, 86400 - 3600, S))  # sorted overall; fine within a user
    # re-sort within each user so a user's sessions are in time order
    sess_start = np.concatenate([np.sort(sess_start[o:o + c]) for o, c in zip(sess_off, sessions)]) if k else sess_start
    sess_len = np.minimum(rng.exponential(600, S) + 60, 3000)
    sess_len[np.repeat(bot, sessions)] = 1500

    day_ts = (dt.datetime.combine(day, dt.time()) - EPOCH).total_seconds()
    blocks = []

    def place(count_per_user):
        ud = np.repeat(np.arange(k), count_per_user)
        sess = sess_off[ud] + np.floor(rng.random(len(ud)) * sessions[ud]).astype(int)
        t = sess_start[sess] + rng.random(len(ud)) * sess_len[sess]
        return ud, t

    def block(name, ud, t, props):
        blocks.append((name, ud, t, props))

    # app_open: one per session, at its start
    ud = np.repeat(np.arange(k), sessions)
    t = sess_start.copy()
    entry = rng.choice(["icon", "push", "link"], len(ud), p=[0.8, 0.12, 0.08])
    entry = np.where(users.platform[idx[ud]] == "web", "browser", entry)
    block("app_open", ud, t, join('{"entry_point":"', s(entry), '"}'))

    def item_ids(m):
        return s(rng.zipf(1.3, m) % 500_000 + 1)

    ud, t = place(impressions)
    m = len(ud)
    pos = rng.integers(0, 40, m)
    surf = rng.choice(SURFACES, m, p=SURFACE_P)
    block("impression", ud, t, join('{"item_id":"i', item_ids(m), '","surface":"', s(surf), '","position":', s(pos), "}"))

    ud, t = place(clicks)
    m = len(ud)
    block("click", ud, t, join('{"item_id":"i', item_ids(m), '","surface":"', s(rng.choice(SURFACES, m, p=SURFACE_P)), '"}'))

    ud, t = place(saves)
    m = len(ud)
    board = s(rng.integers(1, 2_000_000, m))
    surf = s(rng.choice(SURFACES, m, p=SURFACE_P))
    good = join('{"item_id":"i', item_ids(m), '","board_id":"b', board, '","surface":"', surf, '"}')
    broken = join('{"board_id":"b', board, '","surface":"', surf, '"}')
    buggy = (app_version(users, idx[ud], day) == "9.4.0") if m else np.zeros(0, bool)
    block("save", ud, t, pc.if_else(pa.array(buggy, pa.bool_()), broken, good) if m else good)

    ud, t = place(hides)
    m = len(ud)
    reason = rng.choice(["not_relevant", "seen_before", "offensive"], m, p=[0.7, 0.25, 0.05])
    block("hide", ud, t, join('{"item_id":"i', item_ids(m), '","reason":"', s(reason), '"}'))

    ud, t = place(searches)
    m = len(ud)
    used = np.where(users.e2_treat[idx[ud]] & (day >= E2[1]), rng.random(m) < 0.55, rng.random(m) < 0.30)
    block("search", ud, t, join('{"query_length":', s(rng.integers(2, 40, m)), ',"result_count":',
                                s(rng.integers(0, 500, m)), ',"used_autocomplete":', s(np.where(used, "true", "false")), "}"))

    ud, t = place(follows)
    m = len(ud)
    block("follow", ud, t, join('{"target_user_id":"u', s(rng.integers(1, users.n + 1, m)), '"}'))

    # exposure events: 1 second after the user's first session of the day
    for exp_id, flags, treat, surface in [
        (E1[0], exp1, users.e1_treat, "home_feed"),
        (E3[0], exp3, users.e3_treat, "home_feed"),
        (E2[0], exp2, users.e2_treat, "search"),
    ]:
        ud = np.nonzero(flags)[0]
        t = sess_start[sess_off[ud]] + 1
        variant = np.where(treat[idx[ud]], "treatment", "control")
        if exp_id == E1[0]:
            # the assignment-service bug: a few users also logged in the other variant
            fl = flip[ud]
            variant = np.where(fl, np.where(variant == "treatment", "control", "treatment"), variant)
        block("experiment_exposure", ud, t, join('{"experiment_id":"', exp_id, '","variant":"', s(variant),
                                                 '","surface":"', surface, '"}'))

    # --- Assemble -------------------------------------------------------------------------------
    names = np.concatenate([np.full(len(b[1]), b[0]) for b in blocks])
    ud = np.concatenate([b[1] for b in blocks])
    t = np.concatenate([b[2] for b in blocks])
    props = pa.concat_arrays([b[3] for b in blocks])
    m = len(ud)
    uidx = idx[ud]

    # Web typo on Nov 3: one build sent "impresion".
    if day == WEB_TYPO_DAY:
        typo = (names == "impression") & (users.platform[uidx] == "web") & (rng.random(m) < 0.25)
        names = np.where(typo, "impresion", names)

    event_ts = day_ts + t
    # Delivery: most events reach the server within seconds. Some mobile user-days upload late.
    latency = rng.uniform(0.2, 5.0, m)
    late_user = (users.platform[idx] != "web") & (rng.random(k) < 0.04)
    late_days = rng.choice([1, 2, 3], k, p=[0.6, 0.27, 0.13])
    late = late_user[ud]
    latency = np.where(late, late_days[ud] * 86400 + rng.uniform(0, 36000, m), latency)
    server_ts = event_ts + latency

    client_ms = (event_ts * 1000).astype(np.int64)
    broken_clock = rng.random(m)
    client_ms = np.where(broken_clock < 0.0005, 0, client_ms)
    client_ms = np.where((broken_clock >= 0.0005) & (broken_clock < 0.001), client_ms + 10 * 365 * 86400 * 1000, client_ms)

    user_ids = users.ids[uidx].astype(object)
    user_ids[rng.random(m) < 0.0003] = None

    # Experiments the user was exposed to when the event fired (list<struct>), per active user.
    per_user = []
    for j in range(k):
        u = idx[j]
        lst = []
        if users.e1_exposed[u] >= 0 and users.e1_exposed[u] <= d_idx:
            lst.append({"experiment_id": E1[0], "variant": "treatment" if users.e1_treat[u] else "control"})
        if users.e2_exposed[u] >= 0 and users.e2_exposed[u] <= d_idx and not users.e2_crash[u]:
            lst.append({"experiment_id": E2[0], "variant": "treatment" if users.e2_treat[u] else "control"})
        if users.e3_exposed[u] >= 0 and users.e3_exposed[u] <= d_idx:
            lst.append({"experiment_id": E3[0], "variant": "treatment" if users.e3_treat[u] else "control"})
        per_user.append(lst)
    exp_type = pa.list_(pa.struct([("experiment_id", pa.string()), ("variant", pa.string())]))
    experiments = pa.array(per_user, exp_type).take(pa.array(ud))

    context = pa.StructArray.from_arrays(
        [s(users.platform[uidx]), s(app_version(users, uidx, day)), s(users.country[uidx])],
        names=["platform", "app_version", "country"],
    )
    event_ids = join("e", s(np.arange(counter, counter + m)))

    table = pa.table({
        "event_id": event_ids,
        "event_name": s(names),
        "user_id": pa.array(user_ids, pa.string()),
        "client_ts": pa.array(client_ms, pa.int64()),
        "server_ts": pa.array((server_ts * 1_000_000).astype(np.int64), pa.timestamp("us")),
        "context": context,
        "experiments": experiments,
        "properties": props,
    })

    # Client retries: duplicate ~1.5% of events with the same event_id, received a bit later.
    dup = np.nonzero(rng.random(m) < 0.015)[0]
    dups = table.take(pa.array(dup))
    shifted = (server_ts[dup] + rng.uniform(1, 3 * 3600, len(dup))) * 1_000_000
    dups = dups.set_column(dups.schema.get_field_index("server_ts"), "server_ts",
                           pa.array(shifted.astype(np.int64), pa.timestamp("us")))
    return pa.concat_tables([table, dups]), counter + m


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--users", type=int, default=60_000)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--data-dir", default=os.environ.get("LUMEN_DATA_DIR", str(ROOT / "data")),
                        help="where to write the lake (default: env LUMEN_DATA_DIR, else ./data)")
    parser.add_argument("--land-all", action="store_true", help="also copy every partition into data/raw/events")
    args = parser.parse_args()

    rng = np.random.default_rng(args.seed)
    users = Users(args.users, rng)
    data_dir = Path(args.data_dir)
    outbox = data_dir / "outbox" / "events"
    raw = data_dir / "raw"
    for p in [outbox, raw / "events", raw / "users"]:
        shutil.rmtree(p, ignore_errors=True)
    (raw / "users").mkdir(parents=True)
    pq.write_table(users.table(), raw / "users" / "users.parquet")

    counter, total = 1, 0
    with tempfile.TemporaryDirectory() as tmp:
        day = START
        while day <= END:
            table, counter = simulate_day(users, (day - START).days, day, rng, counter)
            pq.write_table(table, Path(tmp) / f"{day}.parquet")
            total += table.num_rows
            day += dt.timedelta(days=1)
        # Repartition by the day the server RECEIVED each event (that is how logs land).
        outbox.mkdir(parents=True)
        con = duckdb.connect()
        con.execute(f"""
            copy (
                select *, cast(server_ts as date) as ingest_date
                from read_parquet('{tmp}/*.parquet')
                order by ingest_date, server_ts
            ) to '{outbox}' (format parquet, partition_by (ingest_date), filename_pattern 'events_{{i}}',
                             overwrite_or_ignore true)
        """)
    parts = sorted(p.name for p in outbox.iterdir())
    print(f"Generated {total:,} raw events for {args.users:,} users in {len(parts)} ingest_date partitions")

    if args.land_all:
        for part in parts:
            shutil.copytree(outbox / part, raw / "events" / part)
            (raw / "events" / part / "_SUCCESS").touch()
        print(f"Landed all partitions in {raw / 'events'}")


if __name__ == "__main__":
    main()
