"""
FastSocket Middleware Engine

Manages registration and execution of middleware pipeline:
Connection -> Authentication -> Authorization -> Validation -> Hub Method
Supports both fn(ctx, next_handler) and fn(ctx) interceptors.
"""

import asyncio
import inspect
from typing import Any, Callable, List
from fastsocket.context import Context, AbortInvocation


class MiddlewarePipeline:
    def __init__(self) -> None:
        self.middlewares: List[Callable[..., Any]] = []

    def use(self, middleware_fn: Callable[..., Any]) -> None:
        """Register a middleware function or class instance."""
        self.middlewares.append(middleware_fn)

    async def execute(self, ctx: Context, final_handler: Callable[[Context], Any]) -> Any:
        """
        Execute the middleware chain, wrapping final_handler.
        """
        if not self.middlewares:
            return await final_handler(ctx)

        async def build_chain(index: int) -> Any:
            if index >= len(self.middlewares):
                return await final_handler(ctx)

            current_mw = self.middlewares[index]
            sig = inspect.signature(current_mw)
            param_count = len([p for p in sig.parameters.values() if p.default == inspect.Parameter.empty])

            async def next_step(c: Context) -> Any:
                return await build_chain(index + 1)

            if param_count >= 2:
                # fn(ctx, next_handler)
                if inspect.iscoroutinefunction(current_mw):
                    return await current_mw(ctx, next_step)
                else:
                    res = current_mw(ctx, next_step)
                    if inspect.isawaitable(res):
                        return await res
                    return res
            else:
                # fn(ctx) - simple interceptor
                if inspect.iscoroutinefunction(current_mw):
                    await current_mw(ctx)
                else:
                    res = current_mw(ctx)
                    if inspect.isawaitable(res):
                        await res
                return await next_step(ctx)

        return await build_chain(0)
