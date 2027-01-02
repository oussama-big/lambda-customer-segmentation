from fusion import fuse, add_label, apply_realtime

def d(cluster, date):
    return {"user_id": "1", "cluster_id": cluster, "updated_at": date}

OLD, NEW = "2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z"

def test_newer_wins():
    assert fuse(d(0, OLD), d(1, NEW))["cluster_id"] == 1
    assert fuse(d(0, NEW), d(1, NEW))["cluster_id"] == 0

def test_label_added_and_migration_counted():
    rt = add_label(d(1, NEW), {1: "B"})
    old = add_label(d(0, OLD), {0: "A"})
    counts, moves = apply_realtime({"A": 1}, [rt], {"1": old})
    assert counts == {"B": 1} and len(moves) == 1
