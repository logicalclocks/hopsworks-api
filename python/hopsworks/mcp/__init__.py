try:
    import fastmcp  # noqa: F401
    import uvicorn  # noqa: F401
except ModuleNotFoundError as e:
    raise ModuleNotFoundError(
        "The Hopsworks MCP server needs the mcp extra. "
        'Install it with `pip install "hopsworks[mcp]"`.',
        name=e.name,
    ) from e

from .run_server import run_server as run_server
from .run_server import run_server_command as run_server_command
from .server import mcp as mcp
