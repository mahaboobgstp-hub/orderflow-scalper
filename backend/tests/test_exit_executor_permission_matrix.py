"""Permission isolation matrix for the four independent exit executors."""
from itertools import product

import pytest

from app.execution.early_reversal_executor import IndependentEarlyReversalExecutor
from app.execution.exchange_timer_executor import ExchangeTimerExecutor
from app.execution.binance_percentage_executor import BinancePercentageExecutor
from app.momentum_survival_executor import IndependentMomentumSurvivalExecutor


class NoopClient:
    async def get_position_risk(self, *args, **kwargs):
        return []


@pytest.mark.parametrize("early,time,percentage,momentum", list(product((False, True), repeat=4)))
def test_all_sixteen_checkbox_combinations_are_independent(early, time, percentage, momentum):
    client = NoopClient()
    executors = {
        "early_reversal": IndependentEarlyReversalExecutor(client),
        "time": ExchangeTimerExecutor(client),
        "percentage": BinancePercentageExecutor(client),
        "momentum": IndependentMomentumSurvivalExecutor(client),
    }

    executors["early_reversal"].configure(enabled=early)
    executors["time"].configure(enabled=time)
    executors["percentage"].configure(enabled=percentage)
    executors["momentum"].configure(enabled=momentum)

    actual = {
        "early_reversal": executors["early_reversal"].status()["enabled"],
        "time": executors["time"].status()["enabled"],
        "percentage": executors["percentage"].status()["enabled"],
        "momentum": executors["momentum"].status()["enabled"],
    }
    assert actual == {
        "early_reversal": early,
        "time": time,
        "percentage": percentage,
        "momentum": momentum,
    }


@pytest.mark.parametrize("executor_name", ["early_reversal", "time", "percentage", "momentum"])
def test_unchecking_one_executor_does_not_change_other_executor_permissions(executor_name):
    client = NoopClient()
    executors = {
        "early_reversal": IndependentEarlyReversalExecutor(client),
        "time": ExchangeTimerExecutor(client),
        "percentage": BinancePercentageExecutor(client),
        "momentum": IndependentMomentumSurvivalExecutor(client),
    }
    for executor in executors.values():
        executor.configure(enabled=True)

    executors[executor_name].configure(enabled=False)

    assert executors[executor_name].status()["enabled"] is False
    assert all(executor.status()["enabled"] is True
               for name, executor in executors.items() if name != executor_name)
