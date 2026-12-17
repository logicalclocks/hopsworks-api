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
#
"""The job script is __main__, whose globals transformation functions run with."""

from __future__ import annotations

import ast
import builtins
import symtable

from tests.utils.conftest import HSFS_UTILS


def test_job_globals_do_not_shadow_builtins():
    # pyspark's max imported as max made the built-in winsorize fail in every training dataset job.
    source = HSFS_UTILS.read_text(encoding="utf-8")

    # The compiler's own scope analysis: it also lists names bound by `global` statements in functions, walrus targets in comprehensions and match captures.
    module_symbols = symtable.symtable(source, str(HSFS_UTILS), "exec").get_symbols()
    bound = {
        symbol.get_name()
        for symbol in module_symbols
        if symbol.is_assigned() or symbol.is_imported() or symbol.is_declared_global()
    }
    shadowed = sorted(name for name in bound if hasattr(builtins, name))

    # A star import binds names the symbol table does not list, such as max from pyspark.sql.functions.
    star_imports = [
        node.module
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.ImportFrom) and node.names[0].name == "*"
    ]

    assert shadowed == []
    assert star_imports == []
