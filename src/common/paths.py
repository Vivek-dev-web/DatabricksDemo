from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]

RAW_DIR = ROOT_DIR / "data" / "raw"
RAW_ECOMMERCE_DIR = RAW_DIR / "ecommerce"
RAW_IOT_DIR = RAW_DIR / "iot"

LAKEHOUSE_DIR = ROOT_DIR / "lakehouse"
BRONZE_DIR = LAKEHOUSE_DIR / "bronze"
SILVER_DIR = LAKEHOUSE_DIR / "silver"
GOLD_DIR = LAKEHOUSE_DIR / "gold"

CHECKPOINT_DIR = ROOT_DIR / "_checkpoints"
