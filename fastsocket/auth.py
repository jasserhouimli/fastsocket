"""
FastSocket Authentication

Provides built-in JWT authentication (with cookie support) and custom auth callback support.
Token sources (in priority order): query param, Authorization header, cookies.
Decoded JWT claims are stored on the connection for access via ctx.claims.
"""

import inspect
from typing import Any, Callable, Dict, List, Optional
from fastapi import WebSocket

try:
    import jwt as pyjwt
    HAS_PYJWT = True
except ImportError:
    pyjwt = None  # type: ignore[assignment]
    HAS_PYJWT = False


class JwtAuth:
    """
    Built-in JWT authentication handler.

    Extracts a JWT token from query params, Authorization header, or cookies,
    decodes it, and extracts user_id from claims.

    Usage:
        from fastsocket.auth import JwtAuth

        jwt_auth = JwtAuth(
            secret="your-secret-key",
            algorithms=["HS256"],
            cookie_name="access_token",
            claims_key="sub",
        )
        hub = Hub("/chat", auth=jwt_auth)
    """

    def __init__(
        self,
        secret: str,
        algorithms: Optional[List[str]] = None,
        cookie_name: Optional[str] = None,
        query_param: str = "token",
        header_name: str = "Authorization",
        claims_key: str = "sub",
        audience: Optional[str] = None,
        issuer: Optional[str] = None,
    ) -> None:
        if not HAS_PYJWT:
            raise ImportError(
                "PyJWT is required for JwtAuth. "
                "Install it with: pip install fastsocket[jwt]"
            )
        self.secret = secret
        self.algorithms = algorithms or ["HS256"]
        self.cookie_name = cookie_name
        self.query_param = query_param
        self.header_name = header_name
        self.claims_key = claims_key
        self.audience = audience
        self.issuer = issuer

    def _extract_token(self, websocket: WebSocket) -> Optional[str]:
        """Extract JWT token from query param, header, or cookie (in priority order)."""
        # 1. Query parameter
        token = websocket.query_params.get(self.query_param)
        if token:
            return token

        # 2. Authorization header (Bearer scheme)
        auth_header = websocket.headers.get(self.header_name.lower(), "")
        if auth_header.lower().startswith("bearer "):
            return auth_header[7:].strip()

        # 3. Cookie
        if self.cookie_name:
            cookie_token = websocket.cookies.get(self.cookie_name)
            if cookie_token:
                return cookie_token

        return None

    def decode(self, websocket: WebSocket) -> Dict[str, Any]:
        """
        Extract and decode the JWT token from the WebSocket request.
        Returns the full decoded claims dictionary.
        Raises ValueError if no token found or token is invalid.
        """
        token = self._extract_token(websocket)
        if not token:
            raise ValueError("No authentication token provided")

        try:
            decode_options: Dict[str, Any] = {}
            kwargs: Dict[str, Any] = {
                "algorithms": self.algorithms,
                "options": decode_options,
            }
            if self.audience:
                kwargs["audience"] = self.audience
            if self.issuer:
                kwargs["issuer"] = self.issuer

            claims = pyjwt.decode(token, self.secret, **kwargs)
            return claims
        except pyjwt.ExpiredSignatureError:
            raise ValueError("Token has expired")
        except pyjwt.InvalidTokenError as e:
            raise ValueError(f"Invalid token: {e}")

    def get_user_id(self, claims: Dict[str, Any]) -> Optional[str]:
        """Extract user_id from decoded claims using the configured claims_key."""
        value = claims.get(self.claims_key)
        return str(value) if value is not None else None


async def resolve_authentication(
    websocket: WebSocket,
    auth_handler: Any
) -> Dict[str, Any]:
    """
    Resolve authentication for a WebSocket connection.

    If auth_handler is a JwtAuth instance, uses built-in JWT decoding.
    If auth_handler is a callable, invokes it with introspected parameters.

    Returns a dict with:
        - "user_id": the extracted user identifier (str or None)
        - "claims": the full JWT claims dict (empty dict for custom auth)
        - "user": the raw return value from custom auth callbacks
    """
    # Built-in JWT authentication
    if isinstance(auth_handler, JwtAuth):
        claims = auth_handler.decode(websocket)
        user_id = auth_handler.get_user_id(claims)
        return {"user_id": user_id, "claims": claims, "user": claims}

    # Custom auth callback
    if callable(auth_handler):
        sig = inspect.signature(auth_handler)
        bound_args: Dict[str, Any] = {}

        # Extract common auth inputs from WebSocket
        token = websocket.query_params.get("token")
        auth_header = websocket.headers.get("authorization", "")
        if not token and auth_header.lower().startswith("bearer "):
            token = auth_header[7:].strip()

        for name, param in sig.parameters.items():
            if name in ("websocket", "ws"):
                bound_args[name] = websocket
            elif name == "token":
                bound_args[name] = token
            elif name == "headers":
                bound_args[name] = websocket.headers
            elif name == "cookies":
                bound_args[name] = websocket.cookies
            elif name == "query_params":
                bound_args[name] = websocket.query_params
            elif param.default is not inspect.Parameter.empty:
                bound_args[name] = param.default

        if inspect.iscoroutinefunction(auth_handler):
            user = await auth_handler(**bound_args)
        else:
            user = auth_handler(**bound_args)

        user_id = _extract_user_id(user)
        return {"user_id": user_id, "claims": {}, "user": user}

    raise ValueError("auth must be a JwtAuth instance or a callable")


def _extract_user_id(user_obj: Any) -> Optional[str]:
    """Extract string user ID from a resolved user object."""
    if user_obj is None:
        return None
    if isinstance(user_obj, (str, int)):
        return str(user_obj)
    if hasattr(user_obj, "id"):
        return str(user_obj.id)
    if isinstance(user_obj, dict) and "id" in user_obj:
        return str(user_obj["id"])
    return str(user_obj)
