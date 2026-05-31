from backend.frameworks import main as _impl
from backend.frameworks.main import *


def _sync_main_globals():
    for name in [
        'get_market_source',
        'sync_market_data',
        'run_market_scanner',
        'process_all_signal_confirmations',
        'get_execution_adapter',
        'execute_confirmed_signals',
        'load_risk_config_from_env',
        'test_connection',
        'run_job',
        'rebuild_positions_from_fills',
        'reset_execution_circuit',
        'execution_circuit_status',
        'is_running',
        'set_running',
        'set_thread',
        'get_thread',
        'bind_context',
        'log_event',
        'observe_request',
        'render_latest',
        'threading',
        'scheduler_main',
        'execution_status',
        'execution_health',
        'execution_circuit_status',
    ]:
        if name in globals():
            setattr(_impl, name, globals()[name])


def run_sync(*args, **kwargs):
    _sync_main_globals()
    return _impl.run_sync(*args, **kwargs)


def run_scanner(*args, **kwargs):
    _sync_main_globals()
    return _impl.run_scanner(*args, **kwargs)


def run_pipeline_endpoint(*args, **kwargs):
    _sync_main_globals()
    return _impl.run_pipeline_endpoint(*args, **kwargs)


def run_confirmations(*args, **kwargs):
    _sync_main_globals()
    return _impl.run_confirmations(*args, **kwargs)


def run_execution(*args, **kwargs):
    _sync_main_globals()
    return _impl.run_execution(*args, **kwargs)


def run_trading_step(*args, **kwargs):
    _sync_main_globals()
    return _impl.run_trading_step(*args, **kwargs)


def get_execution_status(*args, **kwargs):
    _sync_main_globals()
    return _impl.get_execution_status(*args, **kwargs)


def get_execution_health(*args, **kwargs):
    _sync_main_globals()
    return _impl.get_execution_health(*args, **kwargs)


def get_execution_circuit_breaker(*args, **kwargs):
    _sync_main_globals()
    return _impl.get_execution_circuit_breaker(*args, **kwargs)


def reset_execution_circuit_breaker(*args, **kwargs):
    _sync_main_globals()
    return _impl.reset_execution_circuit_breaker(*args, **kwargs)


def reconcile_positions(*args, **kwargs):
    _sync_main_globals()
    return _impl.reconcile_positions(*args, **kwargs)


def recover_positions(*args, **kwargs):
    _sync_main_globals()
    return _impl.recover_positions(*args, **kwargs)


def list_pipeline_runs(*args, **kwargs):
    _sync_main_globals()
    return _impl.list_pipeline_runs(*args, **kwargs)


def get_pipeline_run(*args, **kwargs):
    _sync_main_globals()
    return _impl.get_pipeline_run(*args, **kwargs)


def scheduler_status(*args, **kwargs):
    _sync_main_globals()
    return _impl.scheduler_status(*args, **kwargs)


def scheduler_start(*args, **kwargs):
    _sync_main_globals()
    return _impl.scheduler_start(*args, **kwargs)


def scheduler_stop(*args, **kwargs):
    _sync_main_globals()
    return _impl.scheduler_stop(*args, **kwargs)
