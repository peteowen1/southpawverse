# CLAUDE.md — southpawverse

Boxing ratings, bout history, and 101-year computer-vision biomechanics (`southpaw` R package + `southpaw_py` Python pipeline).
Read `docs/HOME.md` first; `docs/NEXT-STEPS.md` is the active queue and `docs/DECISIONS.md` is the engineering log.

## Shape of the Repo
- **Hybrid single git repo.** `southpaw/` is an installable R package; `src/southpaw_py/` + `scripts/` is the Python CV/modeling stack; `southpawdata/` is a plain working directory (not a submodule).
- **Branch discipline:** Always commit on `dev`; merge to `main` via PR.
- **No data/models/videos in git:** Parquet lakes, DuckDB databases, and raw video clips stay gitignored and publish via GitHub Releases (`piggyback` / `gh release`) and Google Drive (`fptpost@gmail.com`, 30 TB Ultra).
- **Upstream CV lab:** Heavy multi-sport exploratory GPU engines originate in `C:\dev\sports-forensics`; `scripts/sync_from_forensics.py` converts verified study outputs into typed Zstd Parquet files under `southpawdata/`.
