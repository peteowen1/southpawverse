"""southpaw_py: Python CV, calibration, ratings, and release tooling for southpawverse."""
from .paths import DATA_DIR, FORENSICS_DIR, ROOT
from .ratings import calculate_boxing_elo

__all__ = ["ROOT", "DATA_DIR", "FORENSICS_DIR", "calculate_boxing_elo"]
