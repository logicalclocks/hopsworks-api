"""``hops transformation`` — list and register transformation functions.

``list`` enumerates built-in and user-defined transformations. ``create``
registers a new UDF from either an inline Python expression or a file that
defines exactly one ``@udf``-decorated function; we validate via ``ast`` so a
syntax-error in the file is reported before any network call.
"""

from __future__ import annotations

import ast
import importlib.util
import io
import tempfile
import tokenize
from pathlib import Path
from typing import Any

import click
from hopsworks.cli import output, session


@click.group("transformation")
def transformation_group() -> None:
    """Transformation function commands."""


@transformation_group.command("list")
@click.pass_context
def transformation_list(ctx: click.Context) -> None:
    """List every transformation function in the feature store.

    Args:
        ctx: Click context.
    """
    fs = session.get_feature_store(ctx)
    try:
        tfs = fs.get_transformation_functions()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list transformations: {exc}") from exc

    rows = [
        [
            tf.id,
            tf.hopsworks_udf.function_name,
            tf.version,
            ", ".join(tf.hopsworks_udf.return_types) or "-",
        ]
        for tf in tfs or []
    ]
    output.print_table(["ID", "NAME", "VERSION", "OUTPUT TYPE"], rows)


@transformation_group.command("create")
@click.option(
    "--file",
    "file_path",
    type=click.Path(exists=True),
    help="Python file containing one @udf-decorated function.",
)
@click.option(
    "--code",
    help='Inline @udf source, e.g. "@udf(float)\\ndef x(c): return c * 2".',
)
@click.option(
    "--version",
    type=int,
    default=1,
    show_default=True,
    help="Transformation function version.",
)
@click.pass_context
def transformation_create(
    ctx: click.Context, file_path: str | None, code: str | None, version: int
) -> None:
    """Register a new user-defined transformation.

    Either ``--file`` or ``--code`` is required. The source is validated via
    ``ast.parse`` before import so syntax errors surface with a clear message.
    The decorated function is imported in-process and passed to
    ``fs.create_transformation_function()``.

    Security: the source is executed in-process (``_load_udf``) — this is
    arbitrary code execution by design, as the same UDF runs server-side.
    Treat ``--code``/``--file`` as trusted input; never assemble a
    ``hops transformation create --code ...`` invocation from an untrusted
    source (an agent prompt, a CI variable, a web request).

    Args:
        ctx: Click context.
        file_path: Python source path.
        code: Inline Python source.
        version: Transformation function version (the backend rejects a null
            version, so the CLI always sends one; defaults to 1).
    """
    if not file_path and not code:
        raise click.UsageError("Provide either --file or --code.")
    if file_path and code:
        raise click.UsageError("Provide --file or --code, not both.")

    try:
        source = _read_source(file_path) if file_path else (code or "")
        tree = ast.parse(source)
    except (SyntaxError, UnicodeDecodeError) as exc:
        raise click.ClickException(f"Invalid Python source: {exc}") from exc

    fn_name = _single_udf_name(tree)
    if file_path:
        udf = _load_udf(source, fn_name, file_path)
    else:
        # The SDK reads the source file to include module-level imports in the
        # registered UDF, including imports used only on a remote worker.
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transformation.py"
            path.write_bytes(_as_python_reads_it(source))
            udf = _load_udf(source, fn_name, str(path))

    fs = session.get_feature_store(ctx)
    try:
        tf = fs.create_transformation_function(
            transformation_function=udf, version=version
        )
        tf.save()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not create transformation: {exc}") from exc
    output.success(
        "✓ Created transformation %s v%s",
        fn_name,
        getattr(tf, "version", "?"),
    )


def _single_udf_name(tree: ast.Module) -> str:
    """Return the name of the single ``@udf``-decorated function in ``tree``.

    Args:
        tree: Parsed AST of the source.

    Returns:
        The decorated function's name.

    Raises:
        click.ClickException: When there are zero or more than one candidates.
    """
    names: list[str] = []
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        for deco in node.decorator_list:
            target = deco.func if isinstance(deco, ast.Call) else deco
            name = getattr(target, "id", None) or getattr(target, "attr", None)
            if name == "udf":
                names.append(node.name)
                break
    if not names:
        raise click.ClickException(
            "No @udf-decorated function found. Expected exactly one."
        )
    if len(names) > 1:
        raise click.ClickException(
            f"Multiple @udf functions found ({', '.join(names)}); expected exactly one."
        )
    return names[0]


def _as_python_reads_it(source: str) -> bytes:
    """`source` encoded as Python decodes a file: in the encoding its coding comment declares, else UTF-8, its newlines unchanged."""
    try:
        encoding, _ = tokenize.detect_encoding(
            io.BytesIO(source.encode("utf-8")).readline
        )
        return source.encode(encoding)
    except (SyntaxError, UnicodeEncodeError) as exc:
        raise click.ClickException(f"Invalid Python source: {exc}") from exc


def _read_source(file_path: str) -> str:
    """Read a Python file as Python does: UTF-8, unless the file declares another encoding."""
    with tokenize.open(file_path) as source_file:
        return source_file.read()


def _load_udf(source: str, fn_name: str, origin: str) -> Any:
    """Execute ``source`` in an isolated namespace and return the named function.

    We import ``hsfs.hopsworks_udf`` up-front so the ``@udf`` decorator is in
    the module globals the user's source expects.

    Args:
        source: Python source text.
        fn_name: Function to pull out of the namespace post-execution.
        origin: Path from which the SDK can recover the source and imports.

    Returns:
        The decorated callable.
    """
    spec = importlib.util.spec_from_loader(f"hops_cli_udf_{fn_name}", loader=None)
    if spec is None:
        raise click.ClickException("Could not build an import spec for the UDF.")
    module = importlib.util.module_from_spec(spec)
    from hsfs.hopsworks_udf import udf  # noqa: PLC0415

    module.__dict__["udf"] = udf
    try:
        exec(compile(source, origin, "exec"), module.__dict__)  # noqa: S102
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"UDF import failed: {exc}") from exc
    fn = module.__dict__.get(fn_name)
    if fn is None:
        raise click.ClickException(f"Function '{fn_name}' disappeared after import.")
    return fn
