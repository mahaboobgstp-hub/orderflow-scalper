"""Service package initialization."""

from . import operator_control as _operator_control
from .protective_order_reconciliation import attach_protective_reconciliation

attach_protective_reconciliation(_operator_control.router, _operator_control._auth)
