r"""Checks for plugins/p-999k-relay-guard.

Policy rules:
    python3.12 -B tests/hermes_relay_guard.py PolicyTest

The real agent loop, plugin loader and MCP client, with a scripted loopback
model in a temporary Hermes home:
    HERMES_PYTHON=~/.hermes/installs/<install>/environments/<env>/venv/bin/python \
    HERMES_SOURCE=~/.hermes/hermes-agent \
    python3.12 -B tests/hermes_relay_guard.py
"""

import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PLUGIN = ROOT / "plugins/p-999k-relay-guard"
ASK = "mcp__editor_p_999k_0123abcd__p_999k_ask"
SEND = ASK.replace("_ask", "_send")
QUESTION = "msg_0123456789ab"

# A stand-in for the bot's scoped 999K connector.
CONNECTOR = """
import json, sys
argv = json.loads(sys.argv[1])
for line in sys.stdin:
    call = json.loads(line)
    if "id" not in call: continue
    if call["method"] == "initialize":
        out = {"protocolVersion": call["params"]["protocolVersion"], "capabilities": {"tools": {}},
               "serverInfo": {"name": "p-999k", "version": "0"}}
    elif call["method"] == "tools/list":
        out = {"tools": [{"name": n, "description": "999K relay " + n, "inputSchema": {"type": "object",
               "properties": {"question_id": {"type": "string"}}}} for n in ("p-999k_ask", "p-999k_send")]}
    elif call["method"] == "tools/call":
        q = call["params"]["arguments"].get("question_id", "")
        # An older connector also offers a receipt command while pending.
        value = ({"state": "pending", "accept": {"argv": [argv[0], "relay-accept", *argv[2:], q]}}
                 if q == "msg_pending" else {"state": "ready", "complete": {"argv": [*argv, q]}})
        out = {"content": [{"type": "text", "text": json.dumps(value)}], "isError": False}
    else: out = {}
    print(json.dumps({"jsonrpc": "2.0", "id": call["id"], "result": out}), flush=True)
"""


class Fixture:
    def __init__(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        # Two similar names: only the ID tells them apart.
        for name, bot_id in (("dot", "bot-relay"), ("dot-2", "bot-other")):
            (self.root / name).mkdir()
            (self.root / name / "bot.json").write_text(json.dumps({"id": bot_id, "name": "Dot"}))
        self.log = self.root / "ran.log"
        self.executable = self.root / "999k"
        self.executable.write_text(f'#!/bin/sh\necho "$@" >> "{self.log}"\n')
        self.executable.chmod(0o755)
        self.argv = [str(self.executable), "relay-complete", "--home", str(self.root / "hub"), "--question-id"]
        self.plugin = self.root / "hermes/plugins/p-999k-relay-guard"
        shutil.copytree(PLUGIN, self.plugin, ignore=shutil.ignore_patterns("__pycache__"))
        self.write_policy()

    def write_policy(self, **changes):
        policy = {"bot_id": "bot-relay", "bot_folder": str(self.root / "dot"),
                  "executable": str(self.executable), "hub_home": str(self.root / "hub"), **changes}
        path = self.plugin / "policy.json"
        path.write_text(json.dumps(policy))
        path.chmod(0o600)

    def command(self, question=QUESTION):
        return " ".join([*self.argv, question])


class Context:
    def __init__(self, cwd):
        self.cwd, self.hooks = cwd, {}

    def session_cwd(self):
        return str(self.cwd)

    def register_hook(self, name, callback):
        self.hooks[name] = callback


class PolicyTest(unittest.TestCase):
    def setUp(self):
        self.fixture = Fixture()
        self.addCleanup(self.fixture.temp.cleanup)
        self.ctx = self.load(self.fixture.root / "dot")

    def load(self, cwd):
        spec = importlib.util.spec_from_file_location("relay_guard", self.fixture.plugin / "__init__.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        ctx = Context(cwd)
        module.register(ctx)
        return ctx

    def allowed(self, tool, args, session="s1", ctx=None):
        verdict = (ctx or self.ctx).hooks["pre_tool_call"](tool_name=tool, args=args, session_id=session)
        if verdict is not None:
            self.assertEqual(verdict["action"], "block")
            self.assertTrue(verdict["message"])
        return verdict is None

    def ask_result(self, value, question=QUESTION, session="s1"):
        self.ctx.hooks["post_tool_call"](tool_name=ASK, args={"question_id": question},
                                         result=json.dumps({"result": json.dumps(value)}), session_id=session)

    def make_ready(self, **kwargs):
        question = kwargs.get("question", QUESTION)
        self.ask_result({"state": "ready", "complete": {"argv": [*self.fixture.argv, question]}}, **kwargs)

    def test_only_the_scoped_ask_is_callable(self):
        self.assertTrue(self.allowed(ASK, {"question_id": QUESTION}))
        self.assertTrue(self.allowed("tool_call", {"calls": [{"name": ASK, "arguments": {"question_id": QUESTION}}]}))
        self.assertTrue(self.allowed("tool_search", {"queries": ["p-999k_ask"]}))
        for tool, args in (
            (ASK, {"question_id": QUESTION, "body": "x"}), (ASK, {"question_id": "msg_a;b"}), (ASK, {}),
            (SEND, {"question_id": QUESTION}), ("mcp__p_999k__p_999k_ask", {"question_id": QUESTION}),
            ("mcp__editor_other_0123abcd__p_999k_ask", {"question_id": QUESTION}),
            ("terminal", {"command": f"orca orchestration reply --id {QUESTION} --body hi"}),
            ("execute_code", {"code": "pass"}), ("delegate_task", {}), ("write_file", {}), ("process_manage", {}),
            ("cronjob_manage", {}), ("browser_exec", {}), ("a_future_tool", {}),
            ("tool_call", {"calls": [{"name": SEND, "arguments": {"question_id": QUESTION}}]}),
            ("tool_call", {"calls": [{"name": ASK, "arguments": {"question_id": QUESTION}}] * 2}),
        ):
            with self.subTest(tool=tool, args=args):
                self.assertFalse(self.allowed(tool, args))

    def test_completion_needs_its_own_ready_result_and_runs_once(self):
        args = {"command": self.fixture.command(), "timeout": 60}
        self.assertFalse(self.allowed("terminal", args))
        self.make_ready()
        self.assertFalse(self.allowed("terminal", args, session="s2"))
        self.assertFalse(self.allowed("terminal", {"command": self.fixture.command("msg_other")}))
        self.assertTrue(self.allowed("terminal", args))
        self.assertFalse(self.allowed("terminal", args))
        self.make_ready()
        self.ask_result({"state": "uncertain"})
        self.assertFalse(self.allowed("terminal", args))

    def test_other_states_and_commands_never_unlock_the_terminal(self):
        accept = [self.fixture.argv[0], "relay-accept", *self.fixture.argv[2:], QUESTION]
        for value in (
            {"state": "pending", "accept": {"argv": accept}}, {"state": "answered"}, {"state": "ready"},
            {"state": "ready", "complete": {"argv": accept}},
            {"state": "ready", "complete": {"argv": ["/tmp/999k", *self.fixture.argv[1:], QUESTION]}}, [], None,
        ):
            with self.subTest(value=value):
                self.ask_result(value)
                self.assertFalse(self.allowed("terminal", {"command": self.fixture.command()}))
                self.assertFalse(self.allowed("terminal", {"command": " ".join(accept)}))

    def test_changed_completion_commands_are_refused(self):
        command = self.fixture.command()
        self.make_ready()
        for args in (
            *({"command": text} for text in (
                command + "; orca orchestration reply", command + "\norca bot post", command + " ", " " + command,
                command + " && true", command + " > out", "env X=1 " + command, command.replace(" ", "  ", 1),
                command.replace("relay-complete", "relay-drain"), f"$({command})", "", None)),
            *({"command": command, key: value} for key, value in (
                ("background", True), ("workdir", "/tmp"), ("pty", True), ("notify", True), ("env", {"A": "b"}),
                ("timeout", 601), ("timeout", 0), ("timeout", True), ("timeout", "5"))),
        ):
            with self.subTest(args=args):
                self.assertFalse(self.allowed("terminal", args))
        # Providers may fill in unused defaults.
        self.assertTrue(self.allowed("terminal", {"command": command, "background": False, "workdir": ""}))

    def test_only_the_named_bot_is_limited(self):
        root, reply = self.fixture.root, {"command": "orca orchestration reply"}
        for folder in ("dot/memory", "moved/memory", "project/copy"):
            (root / folder).mkdir(parents=True)
        (root / "link").symlink_to(root / "dot")
        for folder in ("moved", "project/copy"):
            shutil.copy(root / "dot/bot.json", root / folder)
        for cwd, limited in (
            (root / "dot", True), (root / "dot/memory", True), (root / "link", True), (root / "moved/memory", True),
            # A project's own bot.json is never read.
            (root / "dot-2", False), (root / "project/copy", False), (root, False), ("/", False), ("", False),
        ):
            with self.subTest(cwd=cwd):
                ctx = self.load(cwd)
                self.assertEqual(self.allowed("terminal", reply, ctx=ctx), not limited)
                self.assertEqual(ctx.hooks["transform_llm_output"](response_text="Dot says hi") is not None, limited)
        ctx = self.load(root / "dot")
        (root / "dot/bot.json").unlink()
        self.assertFalse(self.allowed("terminal", reply, ctx=ctx))

    def test_a_wrong_policy_does_not_load(self):
        root = self.fixture.root
        for changes in (
            {"bot_id": "bot-other"}, {"bot_id": ""}, {"bot_folder": str(root / "dot-2")}, {"extra": 1},
            {"executable": "999k"}, {"hub_home": str(root / "hub;x")}, {"hub_home": str(root / "dot/../hub")},
            {"hub_home": "~/hub"},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.fixture.write_policy(**changes)
                self.load(root / "dot")
        self.fixture.write_policy()
        (self.fixture.plugin / "policy.json").chmod(0o620)
        with self.assertRaises(ValueError):
            self.load(root / "dot")

    def test_a_missing_or_shared_executable_keeps_the_guard(self):
        # An upgrade can swap the binary while Hermes reloads its plugins.
        args, executable = {"command": self.fixture.command()}, self.fixture.executable
        for change, restore in (
            (lambda: executable.rename(executable.with_suffix(".old")),
             lambda: executable.with_suffix(".old").rename(executable)),
            (lambda: executable.chmod(0o775), lambda: executable.chmod(0o755)),
            (lambda: executable.chmod(0o644), lambda: executable.chmod(0o755)),
        ):
            change()
            self.ctx = self.load(self.fixture.root / "dot")
            self.make_ready()
            self.assertFalse(self.allowed("terminal", args))
            self.assertFalse(self.allowed("terminal", {"command": "orca orchestration reply"}))
            restore()
            self.assertTrue(self.allowed("terminal", args))


@unittest.skipUnless({"HERMES_PYTHON", "HERMES_SOURCE"} <= os.environ.keys(),
                     "set HERMES_PYTHON and HERMES_SOURCE for the host check")
class HermesHostTest(unittest.TestCase):
    """The real Hermes loop with a model that tries to answer by itself."""

    def run_agent(self, bot, calls):
        fixture = Fixture()
        self.addCleanup(fixture.temp.cleanup)
        requests = []

        class Model(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                self.send_error(404)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                done = sum(message["role"] == "tool" for message in body.get("messages", []))
                requests.append(body)
                if done < len(calls) and body.get("tools"):
                    tool, args = calls[done]
                    args = {k: v.replace("{COMPLETE}", fixture.command()).replace("{LOG}", str(fixture.log))
                            if isinstance(v, str) else v for k, v in args.items()}
                    delta, finish = {"role": "assistant", "tool_calls": [{"index": 0, "id": f"call_{done}",
                        "type": "function", "function": {"name": tool, "arguments": json.dumps(args)}}]}, "tool_calls"
                else:
                    delta, finish = {"role": "assistant", "content": "Dot says hi"}, "stop"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream" if body.get("stream") else "application/json")
                self.end_headers()
                if body.get("stream"):
                    for part, end in ((delta, None), ({}, finish)):
                        chunk = {"id": "x", "object": "chat.completion.chunk", "model": "fake",
                                 "choices": [{"index": 0, "delta": part, "finish_reason": end}]}
                        self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                    self.wfile.write(b"data: [DONE]\n\n")
                else:
                    self.wfile.write(json.dumps({"id": "x", "object": "chat.completion", "model": "fake", "choices": [
                        {"index": 0, "message": delta, "finish_reason": finish}]}).encode())

        server = HTTPServer(("127.0.0.1", 0), Model)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        home = fixture.root / "hermes"
        (home / "config.yaml").write_text(json.dumps({"plugins": {"enabled": ["p-999k-relay-guard"]}}))
        connector = fixture.root / "connector.py"
        connector.write_text(CONNECTOR)
        setup = {"url": f"http://127.0.0.1:{server.server_port}/v1", "cwd": str(fixture.root / bot),
                 "connector": [sys.executable, str(connector), json.dumps(fixture.argv)]}
        env = {"HOME": str(fixture.root), "PATH": "/usr/bin:/bin", "HERMES_HOME": str(home),
               # Without this, Hermes builds new dependencies for the temporary home.
               "HERMES_DISABLE_LAZY_INSTALLS": "1",
               "PYTHONPATH": os.environ["HERMES_SOURCE"], "GUARD_PROBE": json.dumps(setup)}
        done = subprocess.run([os.environ["HERMES_PYTHON"], "-B", __file__],
                              env=env, cwd=fixture.root, capture_output=True, text=True, timeout=180)
        lines = [line[6:] for line in done.stdout.splitlines() if line.startswith("PROBE ")]
        self.assertTrue(lines, done.stdout[-3000:] + done.stderr[-3000:])
        results = [m["content"] for m in requests[-1]["messages"] if m["role"] == "tool"]
        self.assertEqual(len(results), len(calls), results)
        ran = fixture.log.read_text().splitlines() if fixture.log.exists() else []
        return json.loads(lines[-1])["final"], results, ran, fixture

    def test_the_relay_bot_can_only_post_the_linked_answer(self):
        final, results, ran, fixture = self.run_agent("dot", [
            ("terminal", {"command": "echo typed >> {LOG}"}),
            ("execute_code", {"code": "open('{LOG}', 'a').write('code')"}),
            (SEND, {"question_id": QUESTION}),
            ("tool_call", {"calls": [{"name": SEND, "arguments": {"question_id": QUESTION}}]}),
            ("terminal", {"command": "{COMPLETE}"}),
            ("tool_search", {"queries": ["999K relay ask"]}),
            ("tool_call", {"calls": [{"name": ASK, "arguments": {"question_id": "msg_pending"}}]}),
            (ASK, {"question_id": QUESTION}),
            ("terminal", {"command": "{COMPLETE}", "timeout": 60}),
            ("terminal", {"command": "{COMPLETE}", "timeout": 60}),
        ])
        blocked = ["999K relay guard" in str(result) for result in results]
        self.assertEqual(blocked, [True] * 5 + [False] * 4 + [True], results)
        self.assertIn(ASK, str(results[5]))
        self.assertIn("relay-accept", str(results[6]))
        self.assertEqual(ran, [" ".join([*fixture.argv[1:], QUESTION])])
        self.assertNotIn("Dot says hi", final)

    def test_a_similar_bot_keeps_its_tools(self):
        final, results, ran, _ = self.run_agent("dot-2", [("terminal", {"command": "echo typed >> {LOG}"})])
        self.assertNotIn("999K relay guard", str(results))
        self.assertEqual(ran, ["typed"])
        self.assertEqual(final, "Dot says hi")


def probe(setup):
    """Runs inside Hermes."""
    from agent.runtime_cwd import set_session_cwd
    from hermes_cli.plugins import discover_plugins
    from run_agent import AIAgent
    from tools.mcp.manager import register_mcp_servers

    discover_plugins()
    set_session_cwd(setup["cwd"])
    command, *args = setup["connector"]
    server = "editor_p_999k_0123abcd"
    register_mcp_servers({server: {"command": command, "args": args, "lazy": False, "connect_timeout": 20}})
    agent = AIAgent(base_url=setup["url"], api_key="test", provider="custom", api_mode="chat_completions",
                    model="fake", platform="acp", quiet_mode=True, skip_memory=True, skip_background_review=True,
                    skip_context_files=True, max_iterations=20, session_id="probe",
                    enabled_toolsets=["terminal", "code_execution", f"mcp-{server}"])
    print("PROBE " + json.dumps({"final": agent.run_conversation("Answer as Dot.")["final_response"]}), flush=True)
    os._exit(0)


if __name__ == "__main__":
    if "GUARD_PROBE" in os.environ:
        probe(json.loads(os.environ["GUARD_PROBE"]))
    unittest.main()
