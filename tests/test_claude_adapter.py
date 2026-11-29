from __future__ import annotations

import sys

import pytest
from provider_conformance import ProviderConformanceSubject, ProviderContractTests

from local_agent_workbench.claude_adapter import ClaudeAdapter
from local_agent_workbench.codex_accounts import CodexAccountPool, CodexAccountSlot
from local_agent_workbench.engine import AdapterError, AdapterStart, JobRuntime, ProviderCapability

_CLAUDE_FIXTURE = """\
import json
import os
import sys
from pathlib import Path

home = Path(os.environ["CLAUDE_CONFIG_DIR"])
args = sys.argv[1:]
if args == ["--help"]:
    print("--restricted --safe-mode --strict-mcp-config --mcp-config --settings "
          "--tools --permission-mode --disable-slash-commands --no-chrome "
          "--output-format --resume --json-schema")
    raise SystemExit()
if args == ["auth", "status"]:
    print(json.dumps({"loggedIn": True, "configDirectory": str(home),
                      "authMethod": (home / "mode").read_text()}))
    raise SystemExit()
assert "ANTHROPIC_AUTH_TOKEN" not in os.environ
assert "--restricted" in args and "--safe-mode" in args
assert json.loads(args[args.index("--mcp-config") + 1]) == {"mcpServers": {}}
settings = json.loads(args[args.index("--settings") + 1])
assert settings["disableAllHooks"] and settings["disableClaudeAiConnectors"]
tools = args[args.index("--tools") + 1].split(",") if args[args.index("--tools") + 1] else []
session = "fixture-session"
if "--resume" in args:
    assert args[args.index("--resume") + 1] == session
    (home / "continued").touch()
incoming = sys.stdin.read()
(home / "received").write_text(incoming)
print(json.dumps({"type": "system", "subtype": "init", "cwd": os.getcwd(), "tools": tools,
                  "session_id": session, "mcp_servers": []}), flush=True)
print(json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": incoming,
                  "session_id": session, "usage": {"input_tokens": 3, "output_tokens": 2},
                  "total_cost_usd": 12.34}), flush=True)
"""


@pytest.fixture
def claude(tmp_path):
    program = tmp_path / "fixture-claude"
    program.write_text(f"#!{sys.executable}\n" + _CLAUDE_FIXTURE)
    program.chmod(0o700)
    home = tmp_path / "account"
    home.mkdir()
    (home / "mode").write_text("claude.ai")
    pool = CodexAccountPool((CodexAccountSlot("fixture", home),))
    return lambda: ClaudeAdapter(pool, executable=str(program), login_timeout=2), home


class TestClaudeConformance(ProviderContractTests):
    @pytest.fixture
    def subject(self, claude):
        factory, _ = claude
        return ProviderConformanceSubject(
            factory,
            JobRuntime.CLAUDE,
            "Continue",
            ProviderCapability.STREAMING,
        )


@pytest.mark.anyio
async def test_native_continuation_pins_session_and_does_not_treat_estimate_as_cost(
    tmp_path, claude
):
    factory, home = claude
    adapter = factory()
    session = await adapter.start(AdapterStart("job", "first", tmp_path, allowed_write_paths=()))
    events = [event async for event in adapter.stream(session)]
    assert events[-2].payload == {"input_tokens": 3, "output_tokens": 2, "cost_usd": None}
    await adapter.send(await adapter.resume(session), "same scoped session")
    more = [event async for event in adapter.stream(session)]
    assert more[0].sequence == events[-1].sequence + 1
    assert (home / "continued").exists()
    assert (home / "received").read_text() == "same scoped session"


@pytest.mark.anyio
async def test_api_auth_does_not_receive_prompt(tmp_path, claude):
    factory, home = claude
    (home / "mode").write_text("api_key")
    adapter = factory()
    with pytest.raises(AdapterError):
        await adapter.start(AdapterStart("job", "never forward", tmp_path, allowed_write_paths=()))
    assert not (home / "received").exists()
