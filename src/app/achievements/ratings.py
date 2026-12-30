"""Conservative historical Elo bounds for games with no seating snapshot."""

from bisect import bisect_left, bisect_right
from collections import defaultdict

from app.achievements.source import COLORS


def history(db):
    times = defaultdict(list)
    fields = {"evidence." + k: 1 for k in ("recorded", "snapshot", "players")}
    for job in db.achievement_jobs.find({"status": "done"}, fields):
        f = job["evidence"]
        values = f["snapshot"] or {}
        for uid, c in zip(f["players"], COLORS):
            times[uid].append((f["recorded"], job["_id"], values.get(c + "_before"), values.get(c + "_after")))
    for records in times.values():
        records.sort()
    return times


def bounds(records, f):
    # A rating can change inside the interval from lobby creation to the first action.
    start = bisect_left(records, (f["lo"],))
    stop = bisect_right(records, (f["hi"], f["game"]))
    stop = min(stop, bisect_left(records, (f["recorded"], f["game"])))
    if stop < start:
        return None
    values = []
    for j in range(start, stop + 1):
        before = records[j][2]
        if before is None:
            return None
        if records[j][1] != f["game"] and j and records[j - 1][3] != before:
            return None
        values.append(before)
    return min(values), max(values)


def recover(f, times):
    if f["ratings"]:
        return
    bands = [bounds(times[uid], f) for uid in f["players"]]
    if all(bands):
        f["gaps"] = [bands[1 - i][0] - bands[i][1] for i in (0, 1)]
        if any(a != b for a, b in bands):
            f["issues"].append("elo_interval")
