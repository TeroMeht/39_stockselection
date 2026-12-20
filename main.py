# main.py
import runpy
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent



# Add steps here one at a time as you get each one working.
STEPS = [
     "src/01_fetch_universe.py",
     "src/02_filter_rawdata.py",
     "src/03_filter_liquidity.py",

    # "src/04_sync_monitored_symbols.py",
]


def main() -> None:
    # Optional: `python main.py 1` runs only step 1, `python main.py` runs all listed.
    selected = STEPS
    if len(sys.argv) > 1:
        selected = [STEPS[int(sys.argv[1]) - 1]]

    for step in selected:
        print("=" * 60)
        print(f"Running {step}")
        print("=" * 60)
        t0 = time.time()
        runpy.run_path(str(ROOT / step), run_name="__main__")
        print(f"{step} finished in {time.time() - t0:.1f}s\n")


if __name__ == "__main__":
    main()