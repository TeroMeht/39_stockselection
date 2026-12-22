import logging
import sys
from pathlib import Path

# --- Log level: uncomment exactly one line --------------------------------
# LOG_LEVEL = logging.DEBUG      # everything, including every Polygon request
LOG_LEVEL = logging.INFO         # normal: pipeline steps, counts, warnings
# LOG_LEVEL = logging.WARNING    # only problems (failed days, retries, 429s)
# LOG_LEVEL = logging.ERROR      # only errors
# LOG_LEVEL = logging.CRITICAL   # only fatal errors

LOG_DIR = Path(__file__).resolve().parent.parent / "logs"
LOG_FILE = LOG_DIR / "stockselection.log"

_FMT = logging.Formatter(
    "[%(asctime)s] %(levelname)s %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


def setup_logging(level: int | None = None) -> None:
    """Configure the root logger: log file + console. Safe to call twice.
    Uses LOG_LEVEL unless a level is passed explicitly."""
    root = logging.getLogger()
    root.setLevel(LOG_LEVEL if level is None else level)

    for h in list(root.handlers):
        if getattr(h, "_owned", False):
            root.removeHandler(h)
            h.close()

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    handlers = [
        logging.FileHandler(LOG_FILE, mode="a", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ]
    for h in handlers:
        h.setFormatter(_FMT)
        h._owned = True
        root.addHandler(h)

    for noisy in ("urllib3", "requests", "aiohttp", "asyncio", "websockets"):
        logging.getLogger(noisy).setLevel(logging.WARNING)