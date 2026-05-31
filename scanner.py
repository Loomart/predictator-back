from backend.core.use_cases import scanner as _impl
from backend.core.use_cases.scanner import *


def _sync_scanner_globals():
    for name in ['datetime', 'evaluate_signal_v2']:
        if name in globals():
            setattr(_impl, name, globals()[name])


def run_market_scanner(*args, **kwargs):
    _sync_scanner_globals()
    return _impl.run_market_scanner(*args, **kwargs)
