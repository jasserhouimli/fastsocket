"""
FastSocket Dispatcher

Responsible for:
- O(1) method lookup
- Argument binding (via routing.py)
- Dependency injection (via routing.py)
- Middleware and handler execution
"""

import asyncio
import inspect
import logging
from typing import Any, Callable, Dict, List, Optional, Union
from fastsocket.context import Context, AbortInvocation
from fastsocket.routing import resolve_dependencies_for_func, MethodSignature
from fastsocket import protocol

logger = logging.getLogger("fastsocket.dispatcher")


class Dispatcher:
    def __init__(self) -> None:
        self._methods: Dict[str, MethodSignature] = {}

    def register(self, method_name: str, func: Callable[..., Any]) -> None:
        """Register a Hub method O(1)."""
        self._methods[method_name] = MethodSignature(func)

    def get_method(self, method_name: str) -> Optional[MethodSignature]:
        """O(1) method lookup."""
        return self._methods.get(method_name)

    async def invoke_method(
        self,
        ctx: Context,
        method_name: str,
        arguments: Union[List[Any], Dict[str, Any]],
    ) -> Any:
        """
        Execute a registered Hub method directly, resolving dependencies and binding arguments.
        """
        ms = self.get_method(method_name)
        if not ms:
            raise ValueError(f"Hub method '{method_name}' not found")

        # Resolve FastAPI Depends() injections
        injected_deps = await resolve_dependencies_for_func(ms.func, ctx)

        # Bind parameters
        bound_args = ms.bind_arguments(ctx, arguments, injected_deps)

        # Execute handler
        if inspect.iscoroutinefunction(ms.func):
            return await ms.func(**bound_args)
        else:
            return ms.func(**bound_args)

    async def dispatch(self, ctx: Context, message: Dict[str, Any]) -> Any:
        """
        Dispatch an incoming client Invocation through middleware chain and method execution.
        Uses SignalR field names: 'target' for method, 'invocationId' for correlation.
        """
        target = message.get("target", "")
        arguments = message.get("arguments", [])
        invocation_id = message.get("invocationId")

        async def final_handler(c: Context) -> Any:
            return await self.invoke_method(c, target, arguments)

        try:
            pipeline = getattr(ctx.hub, "middleware_pipeline", None)
            if pipeline:
                result = await pipeline.execute(ctx, final_handler)
            else:
                result = await final_handler(ctx)

            # If client requested a response with invocationId, send Completion
            if invocation_id is not None:
                await ctx.connection.send_json(protocol.create_completion(invocation_id, result=result))
            return result
        except AbortInvocation as abort_exc:
            # Invocation aborted via ctx.abort()
            if invocation_id is not None:
                await ctx.connection.send_json(
                    protocol.create_completion(invocation_id, error=f"Aborted: {abort_exc.reason}")
                )
            if abort_exc.reason and "disconnect" in abort_exc.reason.lower():
                await ctx.connection.close(code=1008, reason=abort_exc.reason)
            return None
        except Exception as exc:
            logger.exception(f"Error dispatching method '{target}': {exc}")
            if invocation_id is not None:
                await ctx.connection.send_json(
                    protocol.create_completion(invocation_id, error=str(exc))
                )
            raise
