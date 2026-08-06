"""Generate synthetic CDC micro-batches for a federal grants/awards feed.

Simulates a streaming source: each micro-batch is a file of change records
(insert / update / delete) for grant awards, arriving over time. Later batches
update or delete records from earlier batches — the change-data-capture pattern
a Delta MERGE upsert must handle, with SCD Type 2 history on the silver table.

Deliberate data-quality issues (nulls, negative amounts, bad status) are injected
for the expectations framework. All data is synthetic; no real award data.
"""
from __future__ import annotations

import itertools
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

_SEQ = itertools.count()   # global monotonic sequence -> unique, ordered cdc_ts

SEED = 77
N_BATCHES = 4
AGENCIES = ["HHS", "DOE", "DOT", "EPA", "NSF", "USDA"]
STATUSES = ["Posted", "Awarded", "Active", "Closed"]
PROGRAMS = ["Research", "Infrastructure", "Education", "Health", "Energy"]


def generate(out_dir: str = "data/landing") -> list[str]:
    rng = random.Random(SEED)
    out = Path(out_dir); out.mkdir(parents=True, exist_ok=True)
    start = datetime(2025, 1, 1)

    def _ts(batch_idx):
        # unique, monotonically-increasing timestamp per record within/across batches
        return (start + timedelta(days=batch_idx, seconds=next(_SEQ))).isoformat()

    # Seed universe of award ids
    award_ids = [f"AWD{n:06d}" for n in range(4000)]
    known: dict[str, dict] = {}
    files = []

    for b in range(N_BATCHES):
        records = []

        # New awards (inserts)
        for _ in range(1200 if b == 0 else 400):
            aid = rng.choice(award_ids)
            if aid in known:
                continue
            rec = {
                "award_id": aid, "agency": rng.choice(AGENCIES),
                "program": rng.choice(PROGRAMS), "status": "Posted",
                "amount": round(rng.uniform(50_000, 5_000_000), 2),
                "recipient_id": f"REC{rng.randrange(9999):04d}",
                "op": "I", "cdc_ts": _ts(b),
            }
            known[aid] = rec
            records.append(dict(rec))

        # Updates to existing awards (status progression / amount revision)
        for aid in rng.sample(list(known), k=min(300, len(known))):
            prev = known[aid]
            new_status = STATUSES[min(STATUSES.index(prev["status"]) + rng.randint(0, 1),
                                      len(STATUSES) - 1)]
            upd = {**prev, "status": new_status,
                   "amount": round(prev["amount"] * rng.uniform(0.95, 1.15), 2),
                   "op": "U", "cdc_ts": _ts(b)}
            known[aid] = upd
            records.append(dict(upd))

        # Deletes (rare withdrawals)
        for aid in rng.sample(list(known), k=min(15, len(known))):
            records.append({**known[aid], "op": "D", "cdc_ts": _ts(b)})
            del known[aid]

        # Inject DQ issues into this batch (~1.5%)
        for _ in range(int(len(records) * 0.01)):
            records[rng.randrange(len(records))]["amount"] = -1
        for _ in range(int(len(records) * 0.005)):
            records[rng.randrange(len(records))]["status"] = "??"

        rng.shuffle(records)
        fp = out / f"awards_cdc_batch_{b:03d}.json"
        fp.write_text(json.dumps(records))
        files.append(str(fp))
        print(f"batch {b}: {len(records)} change records -> {fp.name}")
    return files


if __name__ == "__main__":
    generate()
