from backend.core.use_cases import signal_confirmation_processor as _impl
from backend.core.use_cases.signal_confirmation_processor import (
    process_all_signal_confirmations as _process_all_signal_confirmations,
    process_signal_confirmations as _process_signal_confirmations,
)
from backend.core.use_cases.signal_confirmation_processor import *


def _sync_signal_confirmation_globals():
    if 'datetime' in globals():
        _impl.datetime = datetime
    if 'evaluate_confirmation' in globals():
        _impl.evaluate_confirmation = evaluate_confirmation
    if 'process_signal_confirmations' in globals():
        fn = globals()['process_signal_confirmations']
        _impl.process_signal_confirmations = _process_signal_confirmations if fn is process_signal_confirmations else fn
    if 'process_all_signal_confirmations' in globals():
        fn = globals()['process_all_signal_confirmations']
        _impl.process_all_signal_confirmations = _process_all_signal_confirmations if fn is process_all_signal_confirmations else fn


def process_signal_confirmations(*args, **kwargs):
    _sync_signal_confirmation_globals()
    return _process_signal_confirmations(*args, **kwargs)


def process_all_signal_confirmations(*args, **kwargs):
    _sync_signal_confirmation_globals()
    return _process_all_signal_confirmations(*args, **kwargs)
