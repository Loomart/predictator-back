from backend.core.entities import confirmation_engine as _impl
from backend.core.entities.confirmation_engine import *


def evaluate_confirmation(*args, **kwargs):
    if 'datetime' in globals():
        _impl.datetime = datetime
    return _impl.evaluate_confirmation(*args, **kwargs)
