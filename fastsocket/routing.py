"""
FastSocket Routing and Argument Binding

Binds incoming protocol arguments (list or dict) to Hub method parameters,
handling Context, Pydantic model conversion, and dependency injection.
"""

import inspect
from typing import Any, Callable, Dict, List, Optional, Union
from fastsocket.serializer import HAS_PYDANTIC, BaseModel

try:
    from fastapi.params import Depends as FastAPIDepends
    HAS_FASTAPI_DEPENDS = True
except ImportError:  # pragma: no cover
    HAS_FASTAPI_DEPENDS = False


def is_depends(obj: Any) -> bool:
    """Check if a default value is a FastAPI Depends instance."""
    if HAS_FASTAPI_DEPENDS and isinstance(obj, FastAPIDepends):
        return True
    return False


async def resolve_dependency(
    dep_callable: Callable[..., Any],
    ctx: Any,
    cache: Dict[Any, Any]
) -> Any:
    """
    Resolve a single dependency callable, recursively resolving any sub-dependencies.
    Supports sync/async functions and sync/async generators.
    """
    if dep_callable in cache:
        return cache[dep_callable]

    sig = inspect.signature(dep_callable)
    bound_args: Dict[str, Any] = {}

    for name, param in sig.parameters.items():
        if name == "ctx" or (
            hasattr(param.annotation, "__name__") and param.annotation.__name__ == "Context"
        ):
            bound_args[name] = ctx
        elif is_depends(param.default):
            sub_dep = param.default.dependency
            if sub_dep is None and param.annotation is not inspect.Parameter.empty:
                sub_dep = param.annotation
            if sub_dep:
                bound_args[name] = await resolve_dependency(sub_dep, ctx, cache)
        elif param.default is not inspect.Parameter.empty:
            bound_args[name] = param.default

    if inspect.isasyncgenfunction(dep_callable):
        gen = dep_callable(**bound_args)
        val = await gen.__anext__()
        cache[dep_callable] = val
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
    Inspect a Hub method, resolve any parameter that uses Depends(),
    and return a dictionary of {param_name: resolved_value}.
    """
    if cache is None:
        cache = ctx.services if hasattr(ctx, "services") and ctx.services is not None else {}

    sig = inspect.signature(func)
    resolved: Dict[str, Any] = {}

    for name, param in sig.parameters.items():
        if is_depends(param.default):
            dep_callable = param.default.dependency
            if dep_callable is None and param.annotation is not inspect.Parameter.empty:
                dep_callable = param.annotation
            if dep_callable:
                resolved[name] = await resolve_dependency(dep_callable, ctx, cache)

    return resolved


class MethodSignature:
    """Pre-computed parameter metadata for O(1) argument binding during invocations."""
    def __init__(self, func: Callable[..., Any]) -> None:
        self.func: Callable[..., Any] = func
        self.sig = inspect.signature(func)
        self.params = list(self.sig.parameters.items())
        self.has_ctx_first = False
        if self.params:
            first_name, first_param = self.params[0]
            if first_name == "ctx" or (
                hasattr(first_param.annotation, "__name__") and first_param.annotation.__name__ == "Context"
            ):
                self.has_ctx_first = True

    def bind_arguments(
        self,
        ctx: Any,
        raw_args: Union[List[Any], Dict[str, Any]],
        injected_deps: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Bind ctx, injected dependencies, and raw invocation arguments to method parameters."""
        bound: Dict[str, Any] = {}
        
        # If raw_args is a list, we consume it positionally for non-ctx and non-dependency parameters
        pos_index = 0
        raw_list = raw_args if isinstance(raw_args, list) else []
        raw_dict = raw_args if isinstance(raw_args, dict) else {}

        for idx, (name, param) in enumerate(self.params):
            # 1. Bind ctx if first parameter
            if idx == 0 and self.has_ctx_first:
                bound[name] = ctx
                continue

            # 2. Bind injected dependency
            if name in injected_deps:
                bound[name] = injected_deps[name]
                continue

            # Skip if default is Depends (in case it wasn't in injected_deps for some reason)
            if is_depends(param.default):
                continue

            # 3. Bind from raw arguments
            val = inspect.Parameter.empty
            if isinstance(raw_args, list):
                if pos_index < len(raw_list):
                    val = raw_list[pos_index]
                    pos_index += 1
            elif isinstance(raw_args, dict):
                if name in raw_dict:
                    val = raw_dict[name]
                elif HAS_PYDANTIC and isinstance(param.annotation, type) and issubclass(param.annotation, BaseModel):
                    # If parameter is a BaseModel and not specifically nested under name, try raw_dict directly
                    val = raw_dict

            # If parameter not found in args, check default
            if val is inspect.Parameter.empty:
                if param.default is not inspect.Parameter.empty:
                    bound[name] = param.default
                continue

            # 4. Convert Pydantic models if necessary
            if HAS_PYDANTIC and isinstance(val, dict) and isinstance(param.annotation, type) and issubclass(param.annotation, BaseModel):
                try:
                    val = param.annotation(**val)
                except Exception as e:
                    raise ValueError(f"Failed to validate argument '{name}' for model {param.annotation.__name__}: {e}")

            bound[name] = val

        return bound
