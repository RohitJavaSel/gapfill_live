"""Rotating daily log files + console output."""
from __future__ import annotations
import logging
import logging.handlers
from datetime import datetime

import pytz

from . import config

IST = pytz.timezone('Asia/Kolkata')


def setup_logging(level: int = logging.INFO):
    today   = datetime.now(IST).date().isoformat()
    log_file = config.LOG_DIR / f"live_{today}.log"
    fmt      = logging.Formatter(
        '%(asctime)s %(levelname)-8s %(name)s: %(message)s',
        datefmt='%H:%M:%S',
    )
    root = logging.getLogger()
    root.setLevel(level)
    # Console
    if not any(isinstance(h, logging.StreamHandler) for h in root.handlers):
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        root.addHandler(sh)
    # File
    fh = logging.handlers.RotatingFileHandler(
        log_file, maxBytes=10 * 1024 * 1024, backupCount=5, encoding='utf-8')
    fh.setFormatter(fmt)
    root.addHandler(fh)
