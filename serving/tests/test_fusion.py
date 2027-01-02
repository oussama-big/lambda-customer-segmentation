from fusion import fuse, add_label, apply_realtime, active_realtime_docs

def d(cluster, date, uid="1"):
    return {"user_id": uid, "cluster_id": cluster, "updated_at": date}

OLD, NEW, NEWER = "2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z", "2027-01-02T10:00:00Z"

def test_newer_wins():
    assert fuse(d(0, OLD), d(1, NEW))["cluster_id"] == 1
    assert fuse(d(0, NEW), d(1, NEW))["cluster_id"] == 0
    assert fuse(d(0, NEW), None)["cluster_id"] == 0
    assert fuse(None, d(1, NEW))["cluster_id"] == 1

def test_periodic_batch_overrides_older_speed():
    # Periodic batch recalculation with newer wall-clock timestamp overrides speed drift
    batch_recomputed = d(2, NEWER)
    stale_speed = d(1, NEW)
    assert fuse(batch_recomputed, stale_speed)["cluster_id"] == 2
    rt = add_label(stale_speed, {1: "B"})
    old = add_label(batch_recomputed, {2: "C"})
    counts, moves = apply_realtime({"C": 1}, [rt], {"1": old})
    assert counts == {"C": 1} and moves == []
    assert active_realtime_docs([rt], {"1": old}) == []

def test_label_added_and_migration_counted():
    rt = add_label(d(1, NEW), {1: "B"})
    old = add_label(d(0, OLD), {0: "A"})
    counts, moves = apply_realtime({"A": 1}, [rt], {"1": old})
    assert counts == {"B": 1} and len(moves) == 1
    assert moves[0]["de"] == "A" and moves[0]["vers"] == "B"
    assert len(active_realtime_docs([rt], {"1": old})) == 1
