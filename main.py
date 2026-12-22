import logging

from core.log_setup import setup_logging
from pipeline.runner import run_pipeline

setup_logging()
log = logging.getLogger("main")

if __name__ == "__main__":
    log.info("STOCK SELECTION FILTERING PROCESS STARTED")
    try:
        run_pipeline()
    except Exception:
        log.exception("STOCK SELECTION FILTERING PROCESS FAILED")   # full traceback goes to the file
        raise SystemExit(1)
    log.info("STOCK SELECTION FILTERING PROCESS FINISHED")