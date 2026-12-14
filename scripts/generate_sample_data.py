"""python scripts/generate_sample_data.py --out data/raw --orders 5000"""

import argparse
from pathlib import Path

from olist_pipeline.sample_data import generate_sample_dataset

p = argparse.ArgumentParser()
p.add_argument("--out", default="data/raw")
p.add_argument("--orders", type=int, default=5000)
p.add_argument("--seed", type=int, default=42)
a = p.parse_args()
generate_sample_dataset(Path(a.out), a.orders, a.seed)
print(f"Synthetic dataset written to {a.out}")
