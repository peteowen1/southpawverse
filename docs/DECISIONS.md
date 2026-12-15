# Decisions Log — southpawverse

- **D-01 (2026-12-15):** Adopted hybrid single-repo architecture (`southpaw/` R package + `src/southpaw_py/` Python stack + gitignored `southpawdata/` Parquet lake), matching `dropshotverse` single-repo simplicity while keeping full `piggyback` R package compatibility with `pannaverse`/`torpverse`/`bouncerverse`.
- **D-02 (2026-12-15):** Seeded `southpawdata/cv_bouts.parquet` and `southpawdata/cv_segments.parquet` from `sports-forensics` Study 19 (`1,053` clean deduplicated CV-valid bouts, `12,484` round segments).
