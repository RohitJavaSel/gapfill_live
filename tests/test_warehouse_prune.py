"""Rolling-window retention: bars older than keep_days are dropped while new
bars are added (storage stays flat — 'remove the oldest day, add today')."""
from datetime import timedelta

from backend import warehouse, config


def test_rolling_prune_drops_old_keeps_new(tmp_path, monkeypatch):
    monkeypatch.setattr(config, 'WAREHOUSE_DIR', tmp_path)
    now = warehouse.datetime.now(warehouse.IST)
    old_ts = int((now - timedelta(days=40)).timestamp())   # outside 30d window
    new_ts = int((now - timedelta(days=1)).timestamp())    # inside window

    rows = [
        [old_ts, 1, 1, 1, 1, 100],
        [new_ts, 2, 2, 2, 2, 200],
    ]
    kept_count = warehouse._write_bars('TEST', rows, append=False, keep_days=30)

    assert kept_count == 1
    kept = warehouse._read_rows(warehouse._csv_path('TEST'))
    assert len(kept) == 1
    assert int(float(kept[0][0])) == new_ts


def test_append_then_prune_is_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr(config, 'WAREHOUSE_DIR', tmp_path)
    now = warehouse.datetime.now(warehouse.IST)
    new_ts = int((now - timedelta(days=2)).timestamp())
    warehouse._write_bars('TEST', [[new_ts, 1, 1, 1, 1, 1]], append=False, keep_days=30)
    # Appending a duplicate timestamp must not create a second row
    warehouse._write_bars('TEST', [[new_ts, 1, 1, 1, 1, 1]], append=True, keep_days=30)
    assert warehouse._bar_count(warehouse._csv_path('TEST')) == 1
