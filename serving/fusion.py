"""Merge on read: real time wins only if strictly newer than batch."""
from collections import Counter
from datetime import datetime, timezone

def to_utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)

def fuse(batch, realtime):
    if realtime is None:
        return batch
    if batch is None or to_utc(realtime["updated_at"]) > to_utc(batch["updated_at"]):
        return realtime
    return batch

def add_label(doc, labels):
    """The streaming job writes cluster_id only, so take the name from batch."""
    if doc and not doc.get("segment_label"):
        cid = doc["cluster_id"]
        doc["segment_label"] = labels.get(cid, f"Cluster {cid}")
    return doc

def cluster_labels(db):
    return {r["_id"]: r["label"] for r in db.profil_batch.aggregate(
        [{"$group": {"_id": "$cluster_id", "label": {"$first": "$segment_label"}}}])}

def get_profile_comparison(db, user_id):
    """Return (batch_doc, realtime_doc, fused_doc) with segment labels attached."""
    uid_str = str(user_id).strip()
    candidates = [uid_str, int(uid_str)] if uid_str.isdigit() else [uid_str]
    query = {"user_id": {"$in": candidates}}
    labels = cluster_labels(db)
    batch = add_label(db.profil_batch.find_one(query, {"_id": 0}), labels)
    realtime = add_label(db.profil_temps_reel.find_one(query, {"_id": 0}), labels)
    best = fuse(batch, realtime)
    return batch, realtime, best


def get_profile(db, user_id):
    _, _, best = get_profile_comparison(db, user_id)
    return best

def apply_realtime(batch_counts, realtime_docs, batch_by_user):
    counts, moves = Counter(batch_counts), []
    for rt in realtime_docs:
        old = batch_by_user.get(rt["user_id"])
        if fuse(old, rt) is not rt:
            continue
        counts[rt["segment_label"]] += 1
        if old:
            counts[old["segment_label"]] -= 1
            if old["cluster_id"] != rt["cluster_id"]:
                moves.append({"user_id": rt["user_id"], "de": old["segment_label"],
                              "vers": rt["segment_label"], "date": to_utc(rt["updated_at"])})
    return +counts, moves


def active_realtime_docs(realtime_docs, batch_by_user):
    return [rt for rt in realtime_docs if fuse(batch_by_user.get(rt["user_id"]), rt) is rt]


def overview(db):
    batch_counts = {r["_id"]: r["n"] for r in db.profil_batch.aggregate(
        [{"$group": {"_id": "$segment_label", "n": {"$sum": 1}}}])}
    labels = cluster_labels(db)
    rt = [add_label(d, labels) for d in db.profil_temps_reel.find({}, {"_id": 0})]
    ids = [d["user_id"] for d in rt]
    old = {d["user_id"]: d for i in range(0, len(ids), 10000)
           for d in db.profil_batch.find({"user_id": {"$in": ids[i:i + 10000]}})}
    counts, moves = apply_realtime(batch_counts, rt, old)
    active_rt = active_realtime_docs(rt, old)
    return counts, moves, active_rt


def collection_stats(db):
    return {
        "batch_total": db.profil_batch.estimated_document_count(),
        "realtime_total": db.profil_temps_reel.estimated_document_count(),
    }


def sample_user_id(db):
    doc = db.profil_temps_reel.find_one({}, {"_id": 0, "user_id": 1})
    if not doc:
        doc = db.profil_batch.find_one({}, {"_id": 0, "user_id": 1})
    return str(doc["user_id"]) if doc and doc.get("user_id") is not None else ""
