"""Sequential Boxing Elo with KO/TKO multiplier (mirrors R southpaw::calculate_boxing_elo)."""
from __future__ import annotations

import pandas as pd


def calculate_boxing_elo(
    bouts: pd.DataFrame,
    k: float = 32.0,
    ko_mult: float = 1.25,
    init_elo: float = 1500.0,
) -> pd.DataFrame:
    ratings: dict[str, float] = {}
    counts: dict[str, int] = {}
    has_ko = "is_ko" in bouts.columns
    for row in bouts.itertuples(index=False):
        fa, fb, sa = str(row.fighter_a), str(row.fighter_b), float(row.result_a)
        ra = ratings.get(fa, init_elo)
        rb = ratings.get(fb, init_elo)
        ea = 1.0 / (1.0 + 10.0 ** ((rb - ra) / 400.0))
        ko_flag = bool(has_ko and getattr(row, "is_ko") and sa != 0.5)
        k_eff = k * ko_mult if ko_flag else k
        ratings[fa] = ra + k_eff * (sa - ea)
        ratings[fb] = rb + k_eff * ((1.0 - sa) - (1.0 - ea))
        counts[fa] = counts.get(fa, 0) + 1
        counts[fb] = counts.get(fb, 0) + 1
    out = pd.DataFrame([{"fighter": f, "elo": r, "bouts": counts[f]} for f, r in ratings.items()])
    return out.sort_values("elo", ascending=False).reset_index(drop=True)
