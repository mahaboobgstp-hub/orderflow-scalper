import ast
from pathlib import Path


MAIN_PATH = Path(__file__).resolve().parents[1] / "app" / "main.py"


def _function_calls(function):
    return {
        node.func.attr
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }


def _load_functions():
    tree = ast.parse(MAIN_PATH.read_text(encoding="utf-8"))
    wanted = {"lifespan", "request_monitoring"}
    found = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted:
            found[node.name] = node
    assert wanted <= found.keys()
    return found


def test_lifecycle_state_and_events_are_not_persisted_to_supabase():
    functions = _load_functions()
    for name in ("lifespan", "request_monitoring"):
        calls = _function_calls(functions[name])
        assert "engine_state" not in calls
        assert "system_log" not in calls
        assert "write_heartbeat" not in calls


def test_render_receives_lifecycle_and_http_operational_logs():
    functions = _load_functions()
    lifecycle_source = ast.get_source_segment(MAIN_PATH.read_text(encoding="utf-8"), functions["lifespan"])
    middleware_source = ast.get_source_segment(MAIN_PATH.read_text(encoding="utf-8"), functions["request_monitoring"])
    assert "BACKEND_STARTUP_COMPLETED" in lifecycle_source
    assert "BACKEND_SHUTDOWN_INITIATED" in lifecycle_source
    assert "logger.error" in middleware_source
    assert "logger.exception" in middleware_source
