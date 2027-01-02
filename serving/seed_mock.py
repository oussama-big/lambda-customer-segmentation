"""Fake profiles shaped like the real jobs' output. Use --clean to remove them."""
import random
import sys
from datetime import datetime, timedelta, timezone
from db import get_db, ensure_indexes

LABELS = ["Visiteurs occasionnels", "Paniers à réactiver", "Acheteurs réguliers",
          "Fidèles à forte valeur", "Profil atypique"]
FEATURES = ["recency", "frequency", "monetary", "view_to_purchase_ratio",
            "distinct_categories", "avg_basket", "cart_abandonment_rate"]
IDS = [str(900000000 + i) for i in range(50)]

def doc(uid, source, when):
    cid = random.randrange(5)
    d = {"user_id": uid, "cluster_id": cid, "updated_at": when, "source": source}
    d.update({f: round(random.random() * 10, 2) for f in FEATURES})
    if source == "batch":
        d["segment_label"] = LABELS[cid]
    else:
        d["latency_ms"] = random.randint(500, 4000)
    return d

if __name__ == "__main__":
    db = get_db()
    for coll in (db.profil_batch, db.profil_temps_reel):
        coll.delete_many({"user_id": {"$in": IDS}})
    if "--clean" not in sys.argv:
        ensure_indexes(db)
        base = datetime(2020, 2, 1, tzinfo=timezone.utc)
        db.profil_batch.insert_many([doc(u, "batch", base) for u in IDS])
        db.profil_temps_reel.insert_many(
            [doc(u, "speed", base + timedelta(days=1)) for u in IDS[:20]])
    print("Done")
