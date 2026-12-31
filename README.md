# southpawverse <img src="man/figures/logo.png" align="right" height="139" alt="southpaw hex logo" />

Boxing analytics, fighter ratings, and **101-year broadcast computer-vision biomechanics** (`1920–2025`, `1,053+` full championship and archival bouts, `12,484` round segments, `17.88M` analyzed frames).

Built as a **hybrid single-repo** combining:
- **`southpaw/` (R package):** Clean `piggyback` + `arrow` Parquet loaders (`load_cv_bouts()`, `load_cv_segments()`, `load_fighter_cv_profiles()`), fighter Elo/Glicko ratings, and tidyverse analysis helpers.
- **`src/southpaw_py/` + `scripts/` (Python):** Local RTX 5070 GPU pose biomechanics ingestion, `gemini-decision-1` multimodal QA/tactical tagging, CompuBox calibration, and GitHub Release publishing.
- **`southpawdata/`:** Local Parquet lake (gitignored; synced via GitHub Releases & Google Drive `fptpost@gmail.com`).

## Quick Start

### R (`southpaw`)
```r
devtools::install("C:/dev/southpawverse/southpaw")
library(southpaw)

# Loads local southpawdata/cv_bouts.parquet if present, else fetches GitHub Release via piggyback
bouts <- load_cv_bouts()
profiles <- load_fighter_cv_profiles(bouts, min_bouts = 10)
```

### Python (`southpaw_py`)
```powershell
pip install -e C:\dev\southpawverse --no-deps
python C:\dev\southpawverse\scripts\sync_from_forensics.py
pytest C:\dev\southpawverse\tests -q
```
