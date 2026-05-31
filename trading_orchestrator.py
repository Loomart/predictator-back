from backend.core.use_cases import trading_orchestrator as _impl
from backend.core.use_cases.trading_orchestrator import *


def _sync_trading_orchestrator_globals():
    for name in [
        'datetime',
        'is_execution_circuit_open',
        'propose_order_for_signal',
        'bind_context',
        'log_event',
        'record_failure',
        'record_success',
    ]:
        if name in globals():
            setattr(_impl, name, globals()[name])


def execute_confirmed_signals(*args, **kwargs):
    _sync_trading_orchestrator_globals()
    return _impl.execute_confirmed_signals(*args, **kwargs)


def _apply_fill_to_position(*args, **kwargs):
    return _impl._apply_fill_to_position(*args, **kwargs)
