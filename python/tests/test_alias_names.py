#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
"""The alias of a definition ends with the definition's own name.

The alias modules hopsworks-apigen generates at install time bind each alias to the object its decorator sits on.
A definition inserted between a decorator and the function it was written for takes the alias over, and the generated modules then hand out the wrong object under that name.
The dev environment keeps the modules it generated before the change, so only a fresh install shows it.
"""

from __future__ import annotations

import ast
from pathlib import Path


PACKAGES = ("hopsworks", "hopsworks_common", "hsfs", "hsml")


def _aliases(root: Path):
    for package in PACKAGES:
        for path in sorted((root / package).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(
                    node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
                ):
                    continue
                for decorator in node.decorator_list:
                    if not isinstance(decorator, ast.Call):
                        continue
                    func = decorator.func
                    name = getattr(func, "id", None) or getattr(func, "attr", None)
                    if name != "also_available_as":
                        continue
                    for arg in decorator.args:
                        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                            yield (
                                path.relative_to(root),
                                node.lineno,
                                node.name,
                                arg.value,
                            )


def test_every_alias_names_the_definition_it_decorates():
    root = Path(__file__).resolve().parents[1]
    aliases = list(_aliases(root))
    assert aliases, "no also_available_as decorator found"
    mismatched = [
        f"{path}:{line} {name} is aliased as {alias}"
        for path, line, name, alias in aliases
        if alias.rsplit(".", 1)[-1] != name
    ]
    assert not mismatched, "\n".join(mismatched)
