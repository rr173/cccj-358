"""可控时钟。

生产可直接使用 ``ManualClock``（时间只随显式推进而变，测试结果确定）；
如要接真实墙钟，实现同协议的 ``time()``/``sleep``/``advance`` 即可。
"""
from __future__ import annotations

import asyncio


class ManualClock:
    def __init__(self, start: float = 1_000.0) -> None:
        self._now = float(start)

    def time(self) -> float:
        return self._now

    async def sleep(self, seconds: float) -> None:
        """手动时钟下 sleep 不做真实等待（推进由测试显式控制）。"""
        # 让出一次事件循环，保证与真实 sleep 一样产生挂起点。
        await asyncio.sleep(0)

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("cannot rewind clock")
        self._now += seconds
        return self._now
