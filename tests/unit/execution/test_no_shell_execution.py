"""
M10.1A — AST-level shell-execution guard for src/jarvis/execution/.

Walks all Python files under src/jarvis/execution/ using ast.parse() and
asserts that no file contains:
- subprocess.run
- subprocess.Popen
- subprocess.call
- subprocess.check_call
- subprocess.check_output
- os.system
- os.popen
- shell=True keyword argument

This test passes trivially in M10.1A (no HostServiceExecutor exists yet).
It will automatically catch violations when HostServiceExecutor is written
in M10.1C.

The guard is CI-mandatory: if it fails, the commit MUST NOT be merged.
"""

import ast
import pathlib

# Root of the execution module being guarded
_EXECUTION_ROOT = pathlib.Path(__file__).parents[3] / "src" / "jarvis" / "execution"

# Attribute access patterns that signal shell-adjacent calls
_FORBIDDEN_SUBPROCESS_ATTRS = {
    "run",
    "Popen",
    "call",
    "check_call",
    "check_output",
}

# os-level patterns
_FORBIDDEN_OS_ATTRS = {
    "system",
    "popen",
}


class _ShellGuardVisitor(ast.NodeVisitor):
    """Collect all forbidden shell-execution patterns in an AST."""

    def __init__(self) -> None:
        self.violations: list[str] = []

    def visit_Call(self, node: ast.Call) -> None:
        # Detect subprocess.<attr>(...)
        if isinstance(node.func, ast.Attribute):
            if (
                isinstance(node.func.value, ast.Name)
                and node.func.value.id == "subprocess"
                and node.func.attr in _FORBIDDEN_SUBPROCESS_ATTRS
            ):
                self.violations.append(
                    f"line {node.lineno}: subprocess.{node.func.attr}(...)"
                )

            # Detect os.system(...) / os.popen(...)
            if (
                isinstance(node.func.value, ast.Name)
                and node.func.value.id == "os"
                and node.func.attr in _FORBIDDEN_OS_ATTRS
            ):
                self.violations.append(
                    f"line {node.lineno}: os.{node.func.attr}(...)"
                )

        # Detect shell=True keyword argument in any call
        for kw in node.keywords:
            if kw.arg == "shell" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                self.violations.append(
                    f"line {node.lineno}: shell=True keyword argument detected"
                )

        self.generic_visit(node)


def _collect_python_files(root: pathlib.Path) -> list[pathlib.Path]:
    return sorted(root.rglob("*.py"))


def test_no_shell_execution_in_execution_module():
    """
    Assert that no Python file under src/jarvis/execution/ contains
    subprocess or os-level shell-execution calls.

    Failures here are blocking: they indicate a shell-execution violation
    has been introduced into the execution plane.
    """
    assert _EXECUTION_ROOT.is_dir(), (
        f"Execution module root not found: {_EXECUTION_ROOT}\n"
        "This test must be run from the repository root."
    )

    py_files = _collect_python_files(_EXECUTION_ROOT)
    assert len(py_files) > 0, "No Python files found in execution module."

    all_violations: dict[str, list[str]] = {}

    for py_file in py_files:
        source = py_file.read_text(encoding="utf-8")
        try:
            tree = ast.parse(source, filename=str(py_file))
        except SyntaxError as exc:
            # A file that cannot be parsed is itself a violation signal
            all_violations[str(py_file)] = [f"SyntaxError: {exc}"]
            continue

        visitor = _ShellGuardVisitor()
        visitor.visit(tree)
        if visitor.violations:
            all_violations[str(py_file)] = visitor.violations

    if all_violations:
        report_lines = [
            "SHELL-EXECUTION GUARD FAILURE: Forbidden patterns detected "
            "in src/jarvis/execution/."
        ]
        for filepath, violations in all_violations.items():
            report_lines.append(f"\n  {filepath}:")
            for v in violations:
                report_lines.append(f"    - {v}")
        report_lines.append(
            "\nNo subprocess, os.system, os.popen, or shell=True is "
            "permitted in any executor. Use typed API adapters only."
        )
        raise AssertionError("\n".join(report_lines))


def test_execution_module_files_are_parseable():
    """Secondary guard: all execution module Python files must be valid Python."""
    py_files = _collect_python_files(_EXECUTION_ROOT)
    for py_file in py_files:
        source = py_file.read_text(encoding="utf-8")
        try:
            ast.parse(source, filename=str(py_file))
        except SyntaxError as exc:
            raise AssertionError(
                f"Syntax error in execution module file {py_file}: {exc}"
            ) from exc


def test_guard_covers_host_executor_stub():
    """Verify that host_executor.py (the M10.1A stub) is included in the scan."""
    py_files = _collect_python_files(_EXECUTION_ROOT)
    file_names = {f.name for f in py_files}
    assert "host_executor.py" in file_names, (
        "host_executor.py is missing from src/jarvis/execution/. "
        "M10.1A requires the default-deny stub to exist."
    )
