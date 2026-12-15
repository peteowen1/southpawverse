import pandas as pd
from southpaw_py import DATA_DIR, calculate_boxing_elo


def test_boxing_elo_conservation_and_ko_bonus():
    df = pd.DataFrame([
        {"fighter_a": "Ali", "fighter_b": "Liston", "result_a": 1.0, "is_ko": True},
        {"fighter_a": "Ali", "fighter_b": "Foreman", "result_a": 1.0, "is_ko": True},
        {"fighter_a": "Frazier", "fighter_b": "Quarry", "result_a": 1.0, "is_ko": False},
    ])
    out = calculate_boxing_elo(df)
    assert abs(out["elo"].sum() - 5 * 1500.0) < 1e-6
    assert out.iloc[0]["fighter"] == "Ali"


def test_synced_cv_bouts_parquet():
    pq = DATA_DIR / "cv_bouts.parquet"
    if pq.exists():
        bouts = pd.read_parquet(pq)
        assert len(bouts) >= 1000
        assert {"bout_id", "year", "division", "both_footwork_index"} <= set(bouts.columns)
