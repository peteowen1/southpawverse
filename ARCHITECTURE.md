# Architecture — southpawverse

```
C:\dev\sports-forensics (GPU Turbo Pose + gemini-decision-2 Lab)
        │  scripts/sync_from_forensics.py
        ▼
southpawdata/  (Zstd Parquet: cv_bouts.parquet, cv_segments.parquet, fighter_ratings.parquet)
        ├──► GitHub Releases (peteowen1/southpawverse)  ──► R `southpaw::load_*()` via piggyback + arrow
        └──► Google Drive 30 TB Lake (fptpost@gmail.com) ──► Archival frame Parquet + 6-frame thumbs
```

## Core Tables
1. `cv_bouts.parquet`: Bout-level biomechanical summary (`1,053+` bouts, `1920–2025`, all 14 weight divisions), CompuBox-calibrated pace proxies, stance/guard/footwork/clinch/range splits, and `gd_*` multimodal tags.
2. `cv_segments.parquet`: Round-level (`3-min`) time series (`12,484+` segments) enabling fatigue curves, late-round inside surges, and championship-round (R10–R15) dynamics.
3. `bouts.parquet` *(next)*: Historical title/sanctioned bout ledger feeding division-aware Boxing Elo + KO/decision skill ratings.
