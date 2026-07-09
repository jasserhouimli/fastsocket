"""
FastSocket Dependency Injection

Enables FastAPI-style dependency injection using `Depends()` inside Hub methods and middleware.
Supports async/sync callables, generators, and recursive sub-dependencies.
"""

import asyncio
import inspect
from typing import Any, Callable, Dict, Optional, Type
from fastapi.params import Depends as FastAPIDepends


class Depends:
    """Standalone Depends class if users import directly from fastsocket."""
    def __init__(self, dependency: Optional[Callable[..., Any]] = None, use_cache: bool = True) -> None:
        self.dependency = dependency
        self.use_cache = use_cache


def is_depends(obj: Any) -> bool:
    """Check if default value is a Depends instance (FastAPI or FastSocket)."""
    return isinstance(obj, (FastAPIDepends, Depends))


async def resolve_dependency(
    dep_callable: Callable[..., Any],
    ctx: Any,
    cache: Dict[Any, Any]
) -> Any:
    """
    Resolve a single dependency callable, recursively resolving any sub-dependencies.
    """
    if dep_callable in cache:
        return cache[dep_callable]

    sig = inspect.signature(dep_callable)
    bound_args: Dict[str, Any] = {}

    for name, param in sig.parameters.items():
        if name == "ctx" or param.annotation.__name__ == "Context" if hasattr(param.annotation, "__name__") else False:
            bound_args[name] = ctx
        elif is_depends(param.default):
            sub_dep = param.default.dependency
            if sub_dep is None and param.annotation != inspect.Parameter.empty:
                sub_dep = param.annotation
            if sub_dep:
                bound_args[name] = await resolve_dependency(sub_dep, ctx, cache)
        elif param.annotation != inspect.Parameter.empty and hasattr(param.annotation, "__call__") and inspect.isclass(param.annotation):
            # Try instantiating class or resolving dependency
            bound_args[name] = await resolve_dependency(param.annotation, ctx, cache)

    if inspect.isasyncgenfunction(dep_callable):
        gen = dep_callable(**bound_args)
        val = await gen.__anext__()
        cache[dep_callable] = val
        # Note: cleanup could be run via try/finally in full lifecycle if needed
        return val
    elif inspect.isgeneratorfunction(dep_callable):
        gen = dep_callable(**bound_args)
        val = next(gen)
        cache[dep_callable] = val
        return val
    elif inspect.iscoroutinefunction(dep_callable):
        val = await dep_callable(**bound_args)
        cache[dep_callable] = val
        return val
    else:
        val = dep_callable(**bound_args)
        cache[dep_callable] = val
        return val


async def resolve_dependencies_for_func(
    func: Callable[..., Any],
    ctx: Any,
    cache: Optional[Dict[Any, Any]] = None
) -> Dict[str, Any]:
    """
    Inspect a Hub method or handler function, resolve any parameter that uses Depends(),
    and return a dictionary of {param_name: resolved_value}.
    """
    if cache is None:
        cache = ctx.services if hasattr(ctx, "services") and ctx.services is not None else {}

    sig = inspect.signature(func)
    resolved: Dict[str, Any] = {}

    for name, param in sig.parameters.items():
        if is_depends(param.default):
            dep_callable = param.default.dependency
            if dep_callable is None and param.annotation != inspect.Parameter.empty:
                dep_callable = param.annotation
            if dep_callable:
                resolved[name] = await resolve_dependency(dep_callable, ctx, cache)

    return resolved
