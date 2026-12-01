"""代币金库赎回排队离线演练包。

账务核心 ``app.ledger`` 仅依赖标准库；Flask 应用工厂在导入 ``app.app``
时才需要第三方依赖，便于离线环境单独核对账务。
"""

__all__ = ["create_app"]


def create_app(*args, **kwargs):
    from .app import create_app as _factory

    return _factory(*args, **kwargs)
