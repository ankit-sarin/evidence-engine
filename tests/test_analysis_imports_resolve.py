"""Every name a file under analysis/ imports from this repository is defined
where the import says it is.

HK-12C: two evaluation scripts imported `MODEL` from `engine.agents.extractor`
after that constant was removed, so neither could be imported, and no test saw
it: `test_api_parity.py` looks at `scripts/*.py` only. This one reads syntax
trees and imports nothing, so it runs no script and needs no provider library.
"""

import ast
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
ROOTS = ("engine", "analysis", "scripts")


def _module_file(module: str) -> Path | None:
    base = REPO.joinpath(*module.split("."))
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _is_module(module: str) -> bool:
    return _module_file(module) is not None or REPO.joinpath(*module.split(".")).is_dir()


def _module_level_names(path: Path) -> set[str]:
    """The names bound at module level, inside `if`, `try` and `with` too."""
    names: set[str] = set()

    def visit(node):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                names.add(child.name)
                continue
            if isinstance(child, (ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp,
                                  ast.GeneratorExp)):
                continue
            if isinstance(child, (ast.Import, ast.ImportFrom)):
                names.update(a.asname or a.name.split(".")[0] for a in child.names)
            elif isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store):
                names.add(child.id)
            visit(child)

    visit(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
    return names


def _unresolved(path: Path) -> list[str]:
    package = path.relative_to(REPO).with_suffix("").parts[:-1]
    out = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
        if isinstance(node, ast.Import):
            out += [f"line {node.lineno}: no module {a.name}" for a in node.names
                    if a.name.split(".")[0] in ROOTS and not _is_module(a.name)]
        elif isinstance(node, ast.ImportFrom):
            parts = package[:len(package) - node.level + 1] if node.level else ()
            module = ".".join([*parts, *([node.module] if node.module else [])])
            if module.split(".")[0] not in ROOTS:
                continue
            if not _is_module(module):
                out.append(f"line {node.lineno}: no module {module}")
                continue
            source = _module_file(module)
            defined = _module_level_names(source) if source else set()
            out += [f"line {node.lineno}: {module} defines no {a.name}" for a in node.names
                    if a.name != "*" and a.name not in defined
                    and not _is_module(f"{module}.{a.name}")]
    return out


def test_every_name_analysis_imports_from_the_repository_is_defined():
    files = sorted((REPO / "analysis").rglob("*.py"))
    assert files, "no .py file under analysis/: the test is looking in the wrong place"
    broken = {str(f.relative_to(REPO)): u for f in files if (u := _unresolved(f))}
    assert broken == {}, broken
