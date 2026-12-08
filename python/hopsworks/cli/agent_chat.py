"""The chat contract of an agent, read from its OpenAPI document as the Hopsworks UI reads it.

An agent that serves `/v1/chat/completions` speaks the OpenAI protocol.
Otherwise the first chat-style POST route with a message-like string field, in its query string or JSON body, gets a simple mapping, unless the route requires an input the mapping leaves empty, such as a path parameter.
"""

from __future__ import annotations

import re
from typing import Any


_CHAT_PATH = re.compile(
    r"/(chat|query|message|ask|generate|invoke|completion|predict)s?$", re.IGNORECASE
)
_MESSAGE_FIELD_NAMES = ("message", "prompt", "query", "text", "input")
_SESSION_FIELD_NAMES = ("session_id", "sessionid", "thread_id", "conversation_id")


def from_openapi(document: dict) -> dict[str, Any] | None:
    """The chat contract an agent's OpenAPI document describes.

    Args:
        document: The agent's OpenAPI document.

    Returns:
        The contract, or None when the document describes no chat route.
    """
    operations = _post_operations(document)
    for path in operations:
        if path.rstrip("/").endswith("/v1/chat/completions"):
            return {"protocol": "openai", "path": path}
    for path, operation in operations.items():
        # A path parameter is left as its template, which names no route.
        if "{" in path or not _CHAT_PATH.search(path.rstrip("/")):
            continue
        for mapping in (
            _query_mapping(document, path, operation),
            _body_mapping(document, path, operation),
        ):
            if mapping and _fills_every_required_input(document, operation, mapping):
                return mapping
    return None


def _post_operations(document: dict) -> dict[str, dict]:
    paths = document.get("paths")
    if not isinstance(paths, dict):
        return {}
    operations = {}
    for path, methods in paths.items():
        if isinstance(methods, dict) and isinstance(methods.get("post"), dict):
            post = methods["post"]
            parameters = {
                (parameter.get("in"), parameter["name"]): parameter
                for level in (methods, post)
                for parameter in _parameters(document, level)
            }
            operations[path] = {**post, "parameters": list(parameters.values())}
    return operations


def _parameters(document: dict, operation: dict) -> list[dict]:
    """The operation's parameters that have a name."""
    found = []
    for parameter in operation.get("parameters") or []:
        parameter = _resolved(parameter, document)
        if isinstance(parameter, dict) and isinstance(parameter.get("name"), str):
            found.append(parameter)
    return found


def _fills_every_required_input(document: dict, operation: dict, mapping: dict) -> bool:
    """Whether a request through `mapping` holds every input the operation requires, where it requires it, so its schema accepts it."""
    in_query = mapping["message_field_in"] == "query"
    query = set(mapping.get("extra_query") or {})
    body = set(mapping.get("extra_body") or {})
    (query if in_query else body).add(mapping["message_field_name"])
    for parameter in _parameters(document, operation):
        # A request fills only query parameters, and no header or cookie.
        if parameter.get("required") is True and not (
            parameter.get("in") == "query" and parameter["name"] in query
        ):
            return False
    if in_query:
        request_body = _resolved(operation.get("requestBody"), document)
        return not (
            isinstance(request_body, dict) and request_body.get("required") is True
        )
    return set(_body_schema(document, operation).get("required") or []) <= body


def _query_mapping(document: dict, path: str, operation: dict) -> dict | None:
    """The mapping of a message in the query string, with the session id beside it; both are text."""
    names = [
        parameter["name"]
        for parameter in _parameters(document, operation)
        if parameter.get("in") == "query"
        # OpenAPI 3 types a parameter in its schema, and Swagger 2 on the parameter itself.
        and _is_string(_resolved(parameter.get("schema", parameter), document))
    ]
    message = _first_named(names, _MESSAGE_FIELD_NAMES)
    if message is None:
        return None
    mapping = _mapping(path, "query", message)
    session = _first_named(names, _SESSION_FIELD_NAMES)
    if session is not None:
        mapping["extra_query"] = {session: "$SESSION"}
    return mapping


def _body_mapping(document: dict, path: str, operation: dict) -> dict | None:
    """The mapping of a message in the JSON body, with the session id beside it.

    A body field left unmapped gets no value of this conversation, so a session field is mapped too.
    """
    schema = _body_schema(document, operation)
    properties = schema.get("properties")
    if not isinstance(properties, dict):
        return None
    strings = [
        name for name, sub in properties.items() if _is_string(_resolved(sub, document))
    ]
    message = _body_message(schema, properties, strings)
    if message is None:
        return None
    mapping = _mapping(path, "body", message)
    session = _first_named(strings, _SESSION_FIELD_NAMES)
    if session not in (None, message):
        mapping["extra_body"] = {session: "$SESSION"}
    return mapping


def _body_message(schema: dict, properties: dict, strings: list[str]) -> str | None:
    """The message field: a string named like one, else the one required string, else the only field."""
    named = _first_named(strings, _MESSAGE_FIELD_NAMES)
    if named is not None:
        return named
    required = schema.get("required") or []
    required_strings = [name for name in strings if name in required]
    if len(required_strings) == 1:
        return required_strings[0]
    if len(properties) == 1 and len(strings) == 1:
        return strings[0]
    return None


def _body_schema(document: dict, operation: dict) -> dict:
    """The schema of the operation's JSON request body, which is the body a mapped request sends; empty for a route that takes none."""
    body = _resolved(operation.get("requestBody"), document)
    content = body.get("content") if isinstance(body, dict) else None
    if not isinstance(content, dict):
        return {}
    media_type = next((key for key in content if "json" in key), None)
    if media_type is None:
        return {}
    media = content[media_type]
    schema = (
        _resolved(media.get("schema"), document) if isinstance(media, dict) else None
    )
    return schema if isinstance(schema, dict) else {}


def _is_string(schema: Any) -> bool:
    """Whether the schema is a string, or a union with a string in it, such as an optional string."""
    if not isinstance(schema, dict):
        return False
    kind = schema.get("type")
    if kind == "string" or (isinstance(kind, list) and "string" in kind):
        return True
    variants = []
    for union in ("anyOf", "oneOf"):
        if isinstance(schema.get(union), list):
            variants += schema[union]
    return any(isinstance(v, dict) and v.get("type") == "string" for v in variants)


def _resolved(node: Any, document: dict) -> Any:
    """`node`, or what its local `$ref` points at, None for a reference that leads back to itself."""
    seen = set()
    while isinstance(node, dict) and isinstance(node.get("$ref"), str):
        reference = node["$ref"]
        if reference in seen or not reference.startswith("#/"):
            return None
        seen.add(reference)
        node = document
        for key in reference[2:].split("/"):
            node = node.get(key) if isinstance(node, dict) else None
    return node


def _first_named(names: list[str], wanted: tuple[str, ...]) -> str | None:
    """The first of `names` that is one of `wanted`, ignoring case."""
    return next((name for name in names if name.lower() in wanted), None)


def _mapping(path: str, location: str, field: str) -> dict[str, Any]:
    return {
        "protocol": "simple",
        "path": path,
        "message_field_in": location,
        "message_field_name": field,
    }
