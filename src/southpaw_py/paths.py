"""Portable path resolver for southpawverse."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "southpawdata"
FORENSICS_DIR = Path("C:/dev/sports-forensics/studies/19-boxing-century-database/data")
