"""
FastSocket Dispatcher

Responsible for:
- O(1) method lookup
- Argument binding (via routing.py)
- Dependency injection (via dependency.py)
- Validation
- Middleware and handler execution
"""

import asyncio
import inspect
from typing import Any, Callable, Dict, List, Optional, Union
from fastsocket.context import Context, AbortInvocation
from fastsocket.dependency import resolve_dependencies_for_func
from fastsocket.routing import MethodSignature
from fastsocket import protocol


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
        kwargs: Optional[Dict[str, Any]] = None
    ) -> Any:
        """
        Execute a registered Hub method directly, resolving dependencies and binding arguments.
        """
        ms = self.get_method(method_name)
        if not ms:
            raise ValueError(f"Hub method '{method_name}' not found")

        # Combine arguments and kwargs if kwargs were passed
        if kwargs and isinstance(arguments, dict):
            arguments.update(kwargs)
        elif kwargs and isinstance(arguments, list):
            # Convert list to positional + kwargs handling inside bind_arguments if needed, or pass dict
            pass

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
        Dispatch an incoming client invoke request through middleware chain and method execution.
        """
        method_name = message.get("method", "")
        arguments = message.get("arguments", [])
        invocation_id = message.get("invocation_id")

        async def final_handler(c: Context) -> Any:
            return await self.invoke_method(c, method_name, arguments)

        try:
            pipeline = getattr(ctx.hub, "middleware_pipeline", None)
            if pipeline:
                result = await pipeline.execute(ctx, final_handler)
            else:
                result = await final_handler(ctx)

            # If client requested a response or ACK with invocation_id, send result
            if invocation_id is not None:
                await ctx.connection.send_json(protocol.create_result(invocation_id, result))
            return result
        except AbortInvocation as abort_exc:
            # Invocation aborted via ctx.abort()
            if invocation_id is not None:
                await ctx.connection.send_json(protocol.create_error(f"Aborted: {abort_exc.reason}", invocation_id))
            if abort_exc.reason and "disconnect" in abort_exc.reason.lower():
                await ctx.connection.close(code=1008, reason=abort_exc.reason)
            return None
        except Exception as exc:
            if invocation_id is not None:
                await ctx.connection.send_json(protocol.create_error(str(exc), invocation_id))
            raise
