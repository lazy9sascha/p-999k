"""Keep one Orca relay bot on Hermes from answering for its 999K peer.

Orca shows any orchestration reply from a bot's chat as that bot's answer, so
this guard removes every tool that could write one. In the sessions of the bot
named in policy.json it allows p-999k_ask, the read-only tool catalog and one
relay-complete command per ready result. Other sessions are left alone.
"""

import json
import os
import re
import shlex
import stat
from pathlib import Path

# Orca passes the bot's own MCP server to Hermes, which adds a tag per session.
ASK = re.compile(r"mcp__editor_p_999k_[0-9a-f]{8}__p_999k_ask")
CATALOG = {"tool_search", "tool_describe"}
QUESTION = re.compile(r"msg_[A-Za-z0-9]{1,124}")
SAFE_PATH = re.compile(r"/[A-Za-z0-9/._+:@-]+")
MAX_TIMEOUT = 600  # Hermes runs a longer command in the background.
DENIED = (
    "999K relay guard: not allowed for this bot. Call p-999k_ask with only question_id. "
    "Only after it returns ready, run its relay-complete command once in terminal with no "
    "other arguments. On any other state, stop. Never answer the question yourself."
)
CLOSING = (
    "999K relay turn ended. Only a linked peer answer is posted as a reply. "
    "To ask the peer directly, use 999k ask."
)


def load_policy(path):
    """Read the private policy. A plugin that fails to load guards nothing, so
    stop only for a mistake in the policy itself. Whatever can change later,
    such as the executable, is checked when it is used."""
    policy = json.loads(_trusted(path).read_text(encoding="utf-8"))
    if set(policy) != {"bot_id", "bot_folder", "executable", "hub_home"}:
        raise ValueError("policy.json needs exactly bot_id, bot_folder, executable and hub_home")
    for key in ("bot_folder", "executable", "hub_home"):
        value = policy[key]
        if not SAFE_PATH.fullmatch(value) or os.path.normpath(value) != value:
            raise ValueError(f"{key} must be a plain absolute path")
    if not policy["bot_id"] or _bot_id(policy["bot_folder"]) not in (policy["bot_id"], None):
        raise ValueError("bot_folder does not belong to bot_id")
    return policy


def _trusted(path):
    path = Path(path)
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid not in (0, os.getuid()) or info.st_mode & 0o022:
        raise ValueError(f"{path.name} must be a regular file that only its owner can change")
    return path


def _bot_id(folder):
    """The ID in the bot.json that Orca keeps in each bot's folder."""
    try:
        return json.loads(Path(folder, "bot.json").read_text(encoding="utf-8")).get("id")
    except (OSError, ValueError, AttributeError):
        return None


class Guard:
    def __init__(self, ctx, policy):
        self.ctx = ctx
        self.bot_id = policy["bot_id"]
        self.folder = Path(policy["bot_folder"]).resolve()
        self.command = [policy["executable"], "relay-complete", "--home", policy["hub_home"], "--question-id"]
        self.ready = set()

    def guarded(self):
        cwd = self.ctx.session_cwd()
        if not cwd:
            return False  # Editor sessions always have a folder, so this is another chat.
        cwd, bots = Path(cwd).resolve(), self.folder.parent
        if cwd.is_relative_to(self.folder):
            return True
        # Keep limiting the bot if its folder is renamed. Look only beside it.
        beside = cwd.relative_to(bots).parts if cwd.is_relative_to(bots) else ()
        return bool(beside) and _bot_id(bots / beside[0]) == self.bot_id

    def pre_tool_call(self, tool_name="", args=None, session_id="", **_):
        # Hermes turns an exception here into a block.
        if self.guarded() and not self.allowed(tool_name, args or {}, session_id):
            return {"action": "block", "message": DENIED}
        return None

    def allowed(self, tool, args, session_id):
        if tool in CATALOG:
            return True
        if tool == "tool_call":
            # Hermes unwraps this before the hook, except to revive a dropped connection.
            calls = args.get("calls")
            if set(args) != {"calls"} or not isinstance(calls, list) or len(calls) != 1:
                return False
            tool, args = calls[0].get("name", ""), calls[0].get("arguments")
            return self.is_ask(tool, args)
        if tool == "terminal":
            return self.take_ready(args, session_id)
        return self.is_ask(tool, args)

    @staticmethod
    def is_ask(tool, args):
        return bool(
            ASK.fullmatch(tool)
            and isinstance(args, dict)
            and set(args) == {"question_id"}
            and isinstance(args["question_id"], str)
            and QUESTION.fullmatch(args["question_id"])
        )

    def take_ready(self, args, session_id):
        command, timeout = args.get("command"), args.get("timeout", 1)
        extra = {key for key, value in args.items() if value and key not in ("command", "timeout")}
        if extra or type(timeout) is not int or not 0 < timeout <= MAX_TIMEOUT or not isinstance(command, str):
            return False
        question = command.rpartition(" ")[2]
        # The policy allows only characters that the shell reads literally, so
        # one exact string leaves no room for quoting, chaining or expansion.
        if not QUESTION.fullmatch(question) or command != shlex.join([*self.command, question]):
            return False
        try:
            usable = os.access(_trusted(self.command[0]), os.X_OK)
        except (OSError, ValueError):
            usable = False
        if not usable or not session_id or (session_id, question) not in self.ready:
            return False
        self.ready.remove((session_id, question))
        return True

    def post_tool_call(self, tool_name="", args=None, result=None, session_id="", **_):
        if not self.is_ask(tool_name, args):
            return
        key = (session_id, args["question_id"])
        self.ready.discard(key)
        try:
            answer = json.loads(json.loads(result)["result"])
            if answer["state"] == "ready" and answer["complete"]["argv"] == [*self.command, key[1]]:
                self.ready.add(key)
        except (KeyError, TypeError, ValueError):
            pass

    def transform_llm_output(self, **_):
        return CLOSING if self.guarded() else None


def register(ctx):
    guard = Guard(ctx, load_policy(Path(__file__).with_name("policy.json")))
    for hook in ("pre_tool_call", "post_tool_call", "transform_llm_output"):
        ctx.register_hook(hook, getattr(guard, hook))
