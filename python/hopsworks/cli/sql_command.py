"""A command that takes SQL as an argument."""

from __future__ import annotations

from typing import TYPE_CHECKING

import click


if TYPE_CHECKING:
    from collections.abc import Iterator


class SqlCommand(click.Command):
    """Read an argument that begins with a SQL comment, `-- ...`, as SQL and not as an option.

    The comment ends with its line, so only an argument of several lines holds SQL after it.
    A mistyped option, or an option quoted together with its value, is still refused.
    """

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        return super().parse_args(ctx, list(self._sql_marked(args)))

    def _sql_marked(self, args: list[str]) -> Iterator[str]:
        options = {name for param in self.params for name in param.opts}
        for arg in args:
            is_comment = (
                arg.startswith("--")
                and "\n" in arg.strip()
                and arg.split("=", 1)[0] not in options
            )
            # click reads an argument as an option by its first character.
            yield f" {arg}" if is_comment else arg
