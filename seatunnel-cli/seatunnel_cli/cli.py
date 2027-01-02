#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""SeaTunnel CLI - Interactive terminal interface."""

import argparse
import logging
import os
import re
import sys
import time
from pathlib import Path

from rich.console import Console
from rich.live import Live
from rich.markdown import Markdown
from rich.markup import escape
from rich.panel import Panel
from rich.spinner import Spinner
from rich.syntax import Syntax
from rich.text import Text
from rich.theme import Theme

from prompt_toolkit import prompt as pt_prompt
from prompt_toolkit.completion import WordCompleter
from prompt_toolkit.history import FileHistory

from . import __version__, get_data_dir, rest
from .diagnostics import ParsedError, parse_error
from .llm_provider import create_provider, format_llm_error
from .agents import Orchestrator

logger = logging.getLogger(__name__)


# ─── Theme ───

THEME = Theme({
    "info": "cyan",
    "success": "bold green",
    "warning": "yellow",
    "error": "bold red",
    "heading": "bold magenta",
})

BANNER = r"""
  ____             _____                        _
 / ___|  ___  __ _|_   _|   _ _ __  _ __   ___ | |
 \___ \ / _ \/ _` | | || | | | '_ \| '_ \ / _ \| |
  ___) |  __/ (_| | | || |_| | | | | | | |  __/| |
 |____/ \___|\__,_| |_| \__,_|_| |_|_| |_|\___||_|

"""

WELCOME = f"""[heading]SeaTunnel CLI v{__version__}[/heading]
Generate Apache SeaTunnel configs with natural language.

[info]Commands:[/info]
  Type your request in natural language (Chinese or English)
  [bold]/save <path>[/bold]     — Save config to custom path (auto-saved to .data/last_job.conf)
  [bold]/check[/bold]           — Dry-run validate last config (auto-fixes on failure)
  [bold]/run[/bold]             — Execute last config with SeaTunnel
  [bold]/connectors[/bold]      — List available sources, sinks, and transforms
  [bold]/config[/bold]          — Show/change LLM provider settings
  [bold]/sessions[/bold]        — List recent sessions
  [bold]/resume [id][/bold]     — Resume a previous session
  [bold]/new[/bold]             — Start a fresh session
  [bold]/memory[/bold]          — Show remembered facts
  [bold]/remember <text>[/bold] — Save a fact to memory
  [bold]/forget <id|--all>[/bold] — Delete a memory entry (or all)
  [bold]/clear[/bold]           — Clear conversation history
  [bold]/help[/bold]            — Show this help
  [bold]/quit[/bold]            — Exit
"""


# ─── Credential placeholder helpers for config repair ───

_CRED_KV_RE = re.compile(
    r'((?:password|passwd|secret[-_]?key|access[-_]?key|api[-_]?key|token|'
    r'auth[-_]?token|secret|credential|private[-_]?key)'
    r'\s*=\s*)"([^"]*)"',
    re.IGNORECASE,
)


def _replace_creds_with_placeholders(config: str) -> tuple[str, dict[str, str]]:
    """Replace credential values with ${_CRED_N_} placeholders.

    Returns (safe_config, mapping) where mapping can restore originals.
    """
    cred_map: dict[str, str] = {}
    counter = [0]

    def _replacer(m: re.Match) -> str:
        key_part = m.group(1)  # e.g. 'password = '
        value = m.group(2)
        if value.startswith("${"):
            return m.group(0)  # Already a placeholder, skip
        counter[0] += 1
        placeholder = f"${{_CRED_{counter[0]}_}}"
        cred_map[placeholder] = value
        return f'{key_part}"{placeholder}"'

    safe = _CRED_KV_RE.sub(_replacer, config)
    return safe, cred_map


def _restore_creds_from_placeholders(config: str, cred_map: dict[str, str]) -> str:
    """Restore original credential values from ${_CRED_N_} placeholders."""
    for placeholder, original in cred_map.items():
        config = config.replace(placeholder, original)
    return config


def classify_run_env(config: str, *, submit_via_rest: bool) -> tuple[str, list[str]]:
    """Classify unset ``${ENV}`` placeholders before ``/run``.

    Local ``seatunnel.sh`` inherits this process, so unset placeholders block.
    REST submission posts the config text unchanged; the engine resolves
    placeholders from its own process environment, so the same finding is only
    a confirmation-time warning.

    Returns:
        ``("ok", [])`` when no unset placeholders remain.
        ``("block", error_lines)`` for local CLI submission.
        ``("warn", error_lines)`` for REST submission.

    Other strict validation errors are left to ``/check`` and the engine.
    """
    from .agents import validate_hocon

    strict = validate_hocon(config, strict_env=True)
    if not (
        strict.startswith("INVALID")
        and "Unresolved environment variables" in strict
    ):
        return "ok", []
    lines = [
        line
        for line in strict.splitlines()
        if line.startswith("ERROR:") and "Unresolved environment variables" in line
    ]
    if submit_via_rest:
        return "warn", lines
    return "block", lines


_ERROR_EXCERPT_LIMIT = 3000
_OMITTED_MARKER = "...(earlier frames omitted)...\n"


def _build_failure_report(error_text: str) -> tuple[ParsedError, str]:
    """Parse a raw job failure and render the excerpt that is sent to the model.

    Two separate things happen here on purpose. The parse runs on the *whole*
    text, because the structured fields are cheap and we want them even when
    the trace is far too long to forward. The excerpt keeps the *end* of the
    text, because a Java trace prints the outer wrapper first and the innermost
    ``Caused by`` last -- so cutting the front discards the root cause, the one
    field a repair prompt actually needs. `_run_local` already tail-truncates
    its captured output for the same reason.
    """
    parsed = parse_error(error_text)
    text = error_text or ""
    if len(text) <= _ERROR_EXCERPT_LIMIT:
        return parsed, text
    return parsed, _OMITTED_MARKER + text[-_ERROR_EXCERPT_LIMIT:]


class SeaTunnelCLI:
    """Interactive CLI for SeaTunnel config generation."""

    def __init__(self, console: Console):
        self.console = console
        self.client = None  # initialized lazily; set by _ensure_provider()
        self.history_dir = get_data_dir()

        from .memory import SessionManager, MemoryStore
        self.session_manager = SessionManager(self.history_dir)
        self.memory_store = MemoryStore(self.history_dir)

        self.orchestrator = None  # initialized after provider is ready
        self.last_config: str | None = None
        self._pending_request: str | None = None  # original request awaiting clarification
        self.status_text = ""
        self._live: Live | None = None
        self._stream_buffer = ""
        self._stream_mode: str | None = None
        self._streamed_chat = False
        self._interaction_count = 0

    def _ensure_provider(self) -> bool:
        """Try to create LLM provider and orchestrator.

        Returns True if ready, False if no provider could be created.
        """
        if self.client and self.orchestrator:
            return True
        try:
            self.client = create_provider()
            self.orchestrator = Orchestrator(
                client=self.client,
                on_status=self._show_status,
                on_stream=self._handle_stream,
                memory_store=self.memory_store,
            )
            return True
        except (ValueError, ImportError):
            return False

    def _show_status(self, phase: str, message: str):
        """Display status updates during agent processing."""
        self._stop_live()
        icons = {
            "thinking": "🧠",
            "generating": "⚙️ ",
            "validating": "✅",
            "fixing": "🔧",
        }
        icon = icons.get(phase, "⏳")
        self.status_text = f"{icon} {message}"
        self.console.print(f"  {icon} {message}", style="info")

    def _handle_stream(self, tag: str, event: dict):
        """Handle streaming events from the agent pipeline."""
        etype = event.get("type", "")

        if etype == "text_delta":
            self._stream_buffer += event.get("text", "")

            if self._live is None:
                self._stream_mode = tag
                if tag == "chat":
                    self._streamed_chat = True
                self._live = Live(
                    console=self.console,
                    refresh_per_second=8,
                    transient=(tag == "config"),
                )
                self._live.start()

            if tag == "chat":
                self._live.update(
                    Panel(
                        Markdown(self._stream_buffer),
                        title="🐬 SeaTunnel",
                        border_style="cyan",
                        padding=(1, 2),
                    )
                )
            elif tag == "config":
                self._live.update(
                    Panel(
                        Text(self._stream_buffer, style="dim"),
                        title="⚙️  Generating...",
                        border_style="yellow",
                        padding=(1, 2),
                    )
                )

        elif etype == "message_stop":
            self._stop_live()

    def _stop_live(self):
        """Stop the Live display if active."""
        if self._live is not None:
            self._live.stop()
            self._live = None
        self._stream_buffer = ""
        self._stream_mode = None

    # ─── Session & Memory ───

    def _init_session(self):
        """Resume last session if recent, otherwise start new."""
        latest = self.session_manager.get_latest_session_id()
        if latest:
            try:
                loaded, last_config = self.session_manager.load_session(latest)
                if loaded:
                    self.orchestrator.load_history(loaded)
                    self.last_config = last_config
                    self.console.print(
                        f"  Session: [bold]{latest}[/bold] resumed ({len(loaded)} messages)",
                        style="info",
                    )
                    return
            except Exception:
                pass
        sid = self.session_manager.new_session()
        self.console.print(f"  Session: [bold]{sid}[/bold] (new)", style="info")

        mem_count = len(self.memory_store.get_all())
        if mem_count:
            self.console.print(f"  Memory:  [bold]{mem_count}[/bold] remembered facts", style="info")

    def _save_and_exit(self):
        if self.orchestrator.conversation_history:
            self.session_manager.save_session(
                self.orchestrator.conversation_history,
                last_config=self.last_config,
            )
            try:
                summary = self.session_manager.generate_summary(
                    self.orchestrator.conversation_history, self.client
                )
                self.session_manager.update_summary(summary)
            except Exception:
                pass
        self.console.print("Bye! 👋", style="info")

    def _maybe_extract_memories(self, result: dict | None):
        if result is None:
            return
        should_extract = (
            result.get("type") == "config"
            or (result.get("type") == "chat" and self._interaction_count % 5 == 0)
        )
        if not should_extract:
            return
        try:
            from .memory import extract_memories
            new_facts = extract_memories(
                self.orchestrator.conversation_history,
                self.memory_store.get_all(),
                self.client,
            )
            for fact in new_facts:
                mem_id = self.memory_store.add(
                    content=fact["content"],
                    memory_type=fact["type"],
                    source="auto",
                )
                if mem_id is not None:
                    self.console.print(f"  [dim]💾 Remembered: {fact['content'][:80]} ({mem_id})[/dim]")
        except Exception:
            pass

        # Auto-compact when memories grow too large
        try:
            if self.memory_store.needs_compaction():
                before = len(self.memory_store.get_all())
                removed = self.memory_store.compact(self.client)
                if removed > 0:
                    after = len(self.memory_store.get_all())
                    self.console.print(
                        f"  [dim]🗜️ Memory compacted: {before} → {after} entries[/dim]"
                    )
        except Exception:
            pass

    def _cmd_sessions(self):
        sessions = self.session_manager.list_sessions(limit=10)
        if not sessions:
            self.console.print("  No sessions found.", style="info")
            return
        self.console.print("\n[heading]Recent Sessions:[/heading]")
        for s in sessions:
            marker = " [bold green]*[/bold green]" if s["session_id"] == self.session_manager.current_session_id else ""
            summary = s.get("summary", "") or "[dim]no summary[/dim]"
            self.console.print(
                f"  [bold]{s['session_id']}[/bold]{marker}  "
                f"({s['message_count']} msgs)  {summary}"
            )

    def _cmd_resume(self, session_id: str):
        from .memory import SessionLoadError

        if not session_id:
            sessions = self.session_manager.list_sessions(limit=5)
            for s in sessions:
                if s["session_id"] != self.session_manager.current_session_id:
                    session_id = s["session_id"]
                    break
            if not session_id:
                self.console.print("  No other sessions to resume.", style="warning")
                return
        try:
            self.session_manager.save_session(
                self.orchestrator.conversation_history, last_config=self.last_config
            )
            loaded, last_config = self.session_manager.load_session(session_id)
            self.orchestrator.load_history(loaded)
            self.last_config = last_config
            self._pending_request = None
            self.console.print(
                f"  Resumed [bold]{session_id}[/bold] ({len(loaded)} messages)", style="success"
            )
        except FileNotFoundError:
            self.console.print(f"  Session not found: {session_id}", style="error")
        except SessionLoadError:
            # A kill mid-save can truncate a session file. json.load() would
            # otherwise raise a bare JSONDecodeError here, which escapes this
            # method uncaught and crashes the whole CLI process -- the main
            # loop only guards the prompt call, not command handling.
            self.console.print(
                f"  Session {session_id} is damaged and cannot be resumed.",
                style="error",
            )

    def _cmd_new_session(self):
        if self.orchestrator.conversation_history:
            self.session_manager.save_session(
                self.orchestrator.conversation_history, last_config=self.last_config
            )
            try:
                summary = self.session_manager.generate_summary(
                    self.orchestrator.conversation_history, self.client
                )
                self.session_manager.update_summary(summary)
            except Exception:
                pass
        self.orchestrator.conversation_history.clear()
        self.last_config = None
        self._pending_request = None
        sid = self.session_manager.new_session()
        self.console.print(f"  New session: [bold]{sid}[/bold]", style="success")

    def _cmd_memory(self):
        from .memory import MemoryStore
        memories = self.memory_store.get_all()
        if not memories:
            self.console.print("  No memories. Use /remember <text> to add one.", style="info")
            return
        self.console.print("\n[heading]Memories:[/heading]")
        for mtype in MemoryStore.MEMORY_TYPES:
            typed = [m for m in memories if m["type"] == mtype]
            if typed:
                self.console.print(f"\n  [bold]{mtype.title()}:[/bold]")
                for m in typed:
                    src = " [dim](auto)[/dim]" if m["source"] == "auto" else ""
                    self.console.print(f"    [{m['id']}] {m['content']}{src}")

    def _cmd_remember(self, text: str):
        if not text:
            self.console.print("  Usage: /remember <fact>", style="warning")
            return
        memory_type = self._classify_memory(text)
        mem_id = self.memory_store.add(content=text, memory_type=memory_type, source="explicit")
        if mem_id is None:
            self.console.print(
                "  [error]Rejected:[/error] Memory contains credentials (password, API key, token, etc.).\n"
                "  Credentials are never stored in memory for security reasons.\n"
                "  Tip: Store only non-secret facts (host, port, database name).",
                style="warning",
            )
            return
        self.console.print(
            f"  Saved [bold]{mem_id}[/bold] (type: {memory_type})", style="success"
        )

    def _cmd_forget(self, memory_id: str):
        if not memory_id:
            self.console.print("  Usage: /forget <memory-id> or /forget --all", style="warning")
            return
        if memory_id == "--all":
            count = self.memory_store.clear()
            if count:
                self.console.print(f"  Cleared all {count} memories.", style="success")
            else:
                self.console.print("  No memories to clear.", style="info")
            return
        if self.memory_store.remove(memory_id):
            self.console.print(f"  Removed {memory_id}.", style="success")
        else:
            self.console.print(f"  Not found: {memory_id}", style="error")

    @staticmethod
    def _classify_memory(text: str) -> str:
        text_lower = text.lower()
        if any(kw in text_lower for kw in [
            "host", "port", "url", "jdbc", "broker", "server",
            "user=", "password", "database", ":3306", ":5432",
            ":9092", ":8030", ":8123", "connection",
        ]):
            return "connection"
        if any(kw in text_lower for kw in [
            "prefer", "always", "default", "language", "chinese",
            "english", "parallelism", "format",
        ]):
            return "preference"
        return "project"

    def _cmd_config(self, arg: str):
        """Show or change provider configuration."""
        from .llm_provider import load_config, save_config, _PROVIDERS

        if not arg:
            # Show current config
            config = load_config()
            self.console.print("\n[heading]LLM Provider Configuration:[/heading]")
            self.console.print(f"  Current provider: [bold]{self.client.provider_name}[/bold]")
            self.console.print(f"  Model:            [bold]{self.client.model_id}[/bold]")
            self.console.print(f"  Fast model:       [bold]{self.client.fast_model_id}[/bold]")
            from .llm_provider import get_config_path
            config_file = get_config_path()
            if Path(config_file).exists():
                self.console.print(f"  Config file:      [bold]{config_file}[/bold]")
            else:
                self.console.print(f"  Config file:      [dim]not set (using env/auto-detect)[/dim]")
            self.console.print(f"\n  [dim]Change provider: /config <{', '.join(sorted(_PROVIDERS.keys()))}>[/dim]")
            return

        provider_name = arg.lower()
        if provider_name not in _PROVIDERS:
            self.console.print(
                f"  Unknown provider: {arg}. Available: {', '.join(sorted(_PROVIDERS.keys()))}",
                style="error",
            )
            return

        # Save to config file
        config = load_config()
        config["provider"] = provider_name
        save_config(config)

        # Try to create the new provider
        try:
            from .llm_provider import create_provider
            new_client = create_provider(provider_name)
            self.client = new_client
            self.orchestrator.client = new_client
            self.console.print(
                f"  Provider switched to [bold]{provider_name}[/bold]", style="success"
            )
            self.console.print(f"  Model: [bold]{new_client.model_id}[/bold]", style="info")
            self.console.print(f"  Saved to {get_config_path()}", style="info")
        except Exception as e:
            self.console.print(f"  Failed to init {provider_name}: {e}", style="error")
            self.console.print(
                "  Config saved — provider will be used on next start if credentials are set.",
                style="info",
            )

    @staticmethod
    def run_init(console: Console):
        """Interactive first-time setup. Guides user through provider selection and credentials."""
        from .llm_provider import load_config, save_config, _PROVIDERS, _auto_detect_provider

        console.print("\n[heading]SeaTunnel CLI — Initial Setup[/heading]\n")

        # Security notice
        console.print(
            Panel(
                "[bold]Security Notice:[/bold]\n"
                "- API keys are NEVER stored on disk — only in environment variables\n"
                "- You can enter a key below for this session, or set it in your shell profile\n"
                "- config.json only stores provider name, model IDs, and non-secret settings\n"
                "- Passwords/secrets in generated configs use ${ENV_VAR} placeholders",
                border_style="yellow",
                padding=(0, 2),
            )
        )

        # Show detected credentials
        detected = _auto_detect_provider()
        if detected:
            console.print(f"  Auto-detected credentials for: [bold]{detected}[/bold]\n")

        # ── Step 1: Provider selection (no default — user must choose) ──
        console.print("  [bold]Step 1:[/bold] Choose your LLM provider\n")
        console.print("    [bold]1[/bold]. anthropic  — Anthropic API (Claude)")
        console.print("       Requires: ANTHROPIC_API_KEY")
        console.print("       Get a key: https://console.anthropic.com/settings/keys\n")
        console.print("    [bold]2[/bold]. openai     — OpenAI or any compatible API (GPT, DeepSeek, etc.)")
        console.print("       Requires: OPENAI_API_KEY (and optionally OPENAI_BASE_URL)")
        console.print("       Get a key: https://platform.openai.com/api-keys\n")
        console.print("    [bold]3[/bold]. bedrock    — AWS Bedrock (Claude via AWS)")
        console.print("       Requires: AWS credentials (aws configure / env vars / IAM role)")
        console.print("       Docs: https://docs.aws.amazon.com/bedrock/\n")
        console.print("    [bold]4[/bold]. bedrock-mantle — OpenAI-family models on Bedrock (GPT-5.6 Terra/Sol)")
        console.print("       Requires: AWS credentials + pip install \".[bedrock-mantle]\"")
        console.print("       Note: Responses-API-only models on the bedrock-mantle endpoint\n")
        console.print("    [bold]5[/bold]. orcarouter — OrcaRouter AI gateway (OpenAI-compatible)")
        console.print("       Requires: ORCAROUTER_API_KEY + pip install \".[openai]\"")
        console.print("       Note: many models behind one endpoint, e.g. orcarouter/auto\n")

        try:
            choice = pt_prompt("  Enter your choice (1/2/3/4/5): ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            console.print("\n  Setup cancelled.", style="warning")
            return

        choice_map = {"1": "anthropic", "2": "openai", "3": "bedrock",
                      "4": "bedrock-mantle", "5": "orcarouter"}
        choice = choice_map.get(choice, choice)

        if not choice or choice not in _PROVIDERS:
            console.print(
                f"  [error]Invalid choice: '{choice}'. Please enter 1, 2, 3, 4, or 5.[/error]"
            )
            return

        # Build config
        config = load_config()
        config["provider"] = choice

        # ── Step 2: Credentials ──
        console.print(f"\n  [bold]Step 2:[/bold] Configure credentials for [bold]{choice}[/bold]\n")

        if choice == "anthropic":
            existing = os.environ.get("ANTHROPIC_API_KEY")
            if existing:
                masked = existing[:7] + "..." + existing[-4:] if len(existing) > 15 else "***"
                console.print(f"  ANTHROPIC_API_KEY: [bold green]detected[/bold green] ({masked})")
            else:
                console.print("  ANTHROPIC_API_KEY not found in environment.\n")
                console.print(
                    "  [dim]Persistent (recommended): add to ~/.zshrc or ~/.bashrc:[/dim]\n"
                    "    export ANTHROPIC_API_KEY=sk-ant-...\n",
                )
                try:
                    key_input = pt_prompt(
                        "  Enter API key for this session (or Enter to skip): ",
                    ).strip()
                except (EOFError, KeyboardInterrupt):
                    key_input = ""
                if key_input:
                    os.environ["ANTHROPIC_API_KEY"] = key_input
                    console.print(
                        "  [success]Key set for this session (NOT saved to disk).[/success]"
                    )

        elif choice == "openai":
            existing = os.environ.get("OPENAI_API_KEY")
            if existing:
                masked = existing[:7] + "..." + existing[-4:] if len(existing) > 15 else "***"
                console.print(f"  OPENAI_API_KEY: [bold green]detected[/bold green] ({masked})")
            else:
                console.print("  OPENAI_API_KEY not found in environment.\n")
                console.print(
                    "  [dim]Persistent (recommended): add to ~/.zshrc or ~/.bashrc:[/dim]\n"
                    "    export OPENAI_API_KEY=sk-...\n",
                )
                try:
                    key_input = pt_prompt(
                        "  Enter API key for this session (or Enter to skip): ",
                    ).strip()
                except (EOFError, KeyboardInterrupt):
                    key_input = ""
                if key_input:
                    os.environ["OPENAI_API_KEY"] = key_input
                    console.print(
                        "  [success]Key set for this session (NOT saved to disk).[/success]"
                    )

            # Base URL for compatible APIs
            existing_url = os.environ.get("OPENAI_BASE_URL")
            if existing_url:
                console.print(f"  OPENAI_BASE_URL: [bold]{existing_url}[/bold]")
            else:
                console.print(
                    "\n  [dim]Using a compatible API (Azure OpenAI, DeepSeek, local model, etc.)?[/dim]"
                )
                try:
                    base_url = pt_prompt(
                        "  Enter base URL (or Enter to use default OpenAI endpoint): ",
                    ).strip()
                except (EOFError, KeyboardInterrupt):
                    base_url = ""
                if base_url:
                    os.environ["OPENAI_BASE_URL"] = base_url
                    config.setdefault("settings", {})["openai_base_url"] = base_url
                    console.print(f"  Base URL set: [bold]{base_url}[/bold]")

        elif choice == "orcarouter":
            existing = os.environ.get("ORCAROUTER_API_KEY")
            if existing:
                masked = existing[:7] + "..." + existing[-4:] if len(existing) > 15 else "***"
                console.print(f"  ORCAROUTER_API_KEY: [bold green]detected[/bold green] ({masked})")
            else:
                console.print("  ORCAROUTER_API_KEY not found in environment.\n")
                console.print(
                    "  [dim]Persistent (recommended): add to ~/.zshrc or ~/.bashrc:[/dim]\n"
                    "    export ORCAROUTER_API_KEY=orc_...\n"
                    "  [dim]Get a key: https://www.orcarouter.ai[/dim]\n",
                )
                try:
                    key_input = pt_prompt(
                        "  Enter API key for this session (or Enter to skip): ",
                    ).strip()
                except (EOFError, KeyboardInterrupt):
                    key_input = ""
                if key_input:
                    os.environ["ORCAROUTER_API_KEY"] = key_input
                    console.print(
                        "  [success]Key set for this session (NOT saved to disk).[/success]"
                    )

        elif choice in ("bedrock", "bedrock-mantle"):
            console.print("  AWS Bedrock requires AWS credentials.\n")
            if choice == "bedrock-mantle":
                console.print(
                    "  [dim]bedrock-mantle also requires the optional extra:[/dim]\n"
                    "    pip install \".[bedrock-mantle]\"   "
                    "[dim](openai SDK + aws-bedrock-token-generator)[/dim]\n"
                )
            console.print(
                "  [dim]Options:[/dim]\n"
                "    - aws configure           (interactive setup)\n"
                "    - export AWS_ACCESS_KEY_ID=... && export AWS_SECRET_ACCESS_KEY=...\n"
                "    - IAM role (EC2/ECS)      (automatic)\n"
                "    - export AWS_PROFILE=...  (named profile)\n"
            )
            try:
                import boto3
                sts = boto3.client("sts")
                identity = sts.get_caller_identity()
                console.print(
                    f"  AWS credentials: [bold green]valid[/bold green] "
                    f"(Account: {identity.get('Account', 'unknown')})"
                )
            except ImportError:
                console.print(
                    "  [error]boto3 not installed. Install it: pip install boto3[/error]"
                )
            except Exception:
                console.print(
                    "  [warning]AWS credentials not detected. "
                    "Run 'aws configure' or set environment variables.[/warning]"
                )

            # Region
            region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
            if region:
                console.print(f"  AWS Region: [bold]{region}[/bold]")
            else:
                try:
                    region_input = pt_prompt(
                        "  Enter AWS region (e.g., us-east-1): ",
                    ).strip()
                except (EOFError, KeyboardInterrupt):
                    region_input = ""
                if region_input:
                    os.environ["AWS_REGION"] = region_input
                    console.print(f"  Region set: [bold]{region_input}[/bold]")

        # ── Step 3: Model selection (optional) ──
        console.print(f"\n  [bold]Step 3:[/bold] Model selection (optional)\n")

        # Show provider-specific defaults
        if choice == "anthropic":
            default_model = "claude-sonnet-4-20250514"
            default_fast = "claude-haiku-4-5-20251001"
            model_env = "ANTHROPIC_MODEL"
            fast_env = "ANTHROPIC_SMALL_FAST_MODEL"
        elif choice == "openai":
            default_model = "gpt-4o"
            default_fast = "gpt-4o-mini"
            model_env = "OPENAI_MODEL"
            fast_env = "OPENAI_SMALL_FAST_MODEL"
        elif choice == "orcarouter":
            default_model = "orcarouter/auto"
            default_fast = "orcarouter/auto"
            model_env = "ORCAROUTER_MODEL"
            fast_env = "ORCAROUTER_SMALL_FAST_MODEL"
        elif choice == "bedrock-mantle":
            default_model = "openai.gpt-5.6-terra"
            default_fast = "openai.gpt-5.6-terra"
            model_env = "OPENAI_MODEL"
            fast_env = "OPENAI_SMALL_FAST_MODEL"
        else:  # bedrock
            default_model = "us.anthropic.claude-sonnet-4-20250514-v1:0"
            default_fast = "us.anthropic.claude-haiku-4-5-20251001-v1:0"
            model_env = "ANTHROPIC_MODEL"
            fast_env = "ANTHROPIC_SMALL_FAST_MODEL"

        console.print(f"  Primary model (for config generation):")
        console.print(f"    Default: [dim]{default_model}[/dim]")
        console.print(f"    Env var: [dim]{model_env}[/dim]")
        try:
            model_input = pt_prompt(
                f"  Enter model ID (or Enter for default): ",
            ).strip()
        except (EOFError, KeyboardInterrupt):
            model_input = ""

        console.print(f"\n  Fast model (for lightweight tasks like slot checking):")
        console.print(f"    Default: [dim]{default_fast}[/dim]")
        console.print(f"    Env var: [dim]{fast_env}[/dim]")
        try:
            fast_model_input = pt_prompt(
                f"  Enter fast model ID (or Enter for default): ",
            ).strip()
        except (EOFError, KeyboardInterrupt):
            fast_model_input = ""

        # Save model overrides to config (non-secret)
        if model_input or fast_model_input:
            config.setdefault("models", {}).setdefault(choice, {})
            if model_input:
                config["models"][choice]["model"] = model_input
            if fast_model_input:
                config["models"][choice]["fast_model"] = fast_model_input

        # ── Save & validate ──
        save_config(config)
        from .llm_provider import get_config_path
        console.print(f"\n  Config saved to: [bold]{get_config_path()}[/bold]")

        # Try to create the provider
        try:
            from .llm_provider import create_provider
            client = create_provider(choice)
            console.print(
                Panel(
                    f"Provider:   [bold]{choice}[/bold]\n"
                    f"Model:      [bold]{client.model_id}[/bold]\n"
                    f"Fast model: [bold]{client.fast_model_id}[/bold]\n"
                    f"Status:     [bold green]ready[/bold green]",
                    title="Setup Complete",
                    border_style="green",
                    padding=(0, 2),
                )
            )
        except Exception as e:
            console.print(
                Panel(
                    f"Provider:   [bold]{choice}[/bold]\n"
                    f"Status:     [bold yellow]credentials needed[/bold yellow]\n"
                    f"Error:      {e}\n\n"
                    f"Set the required environment variable and restart,\n"
                    f"or re-run: [bold]seatunnel --init[/bold]",
                    title="Setup Incomplete",
                    border_style="yellow",
                    padding=(0, 2),
                )
            )

        # SEATUNNEL_HOME hint
        from . import get_seatunnel_home
        st_home = get_seatunnel_home()
        if st_home:
            console.print(f"  SEATUNNEL_HOME: [bold green]{st_home}[/bold green]")
            if not os.environ.get("SEATUNNEL_HOME"):
                console.print("  [dim](auto-detected from package location)[/dim]")
        else:
            console.print(
                "\n  [bold]Optional:[/bold] Set SEATUNNEL_HOME for /check, /run and connector metadata:\n"
                "    export SEATUNNEL_HOME=/path/to/apache-seatunnel\n"
                "  [dim]Add to ~/.zshrc or ~/.bashrc for persistence.[/dim]"
            )

        console.print()

    def run_interactive(self):
        """Main interactive loop."""
        self.console.print(BANNER, style="bold cyan")
        self.console.print(Panel(WELCOME, border_style="cyan", padding=(1, 2)))

        if not self._ensure_provider():
            # No provider configured — run setup wizard
            self.console.print(
                Panel(
                    "No LLM provider configured yet.\n"
                    "Let's set one up now — it only takes a moment.",
                    title="First-Time Setup",
                    border_style="yellow",
                    padding=(1, 2),
                )
            )
            self.run_init(self.console)
            if not self._ensure_provider():
                self.console.print(
                    "\n[error]Provider still not ready. "
                    "Set the required environment variables and restart.[/error]\n"
                    "  Or re-run: [bold]seatunnel --init[/bold]",
                    style="error",
                )
                return
        self._check_env()

        self._init_session()

        history = FileHistory(str(self.history_dir / "history.txt"))

        command_completer = WordCompleter(
            ["/save", "/check", "/run", "/connectors", "/config", "/clear", "/help",
             "/quit", "/exit", "/sessions", "/resume", "/new", "/memory", "/remember", "/forget"],
            sentence=True,
        )

        while True:
            try:
                user_input = pt_prompt(
                    "\n🐬 SeaTunnel > ",
                    history=history,
                    completer=command_completer,
                ).strip()
            except (EOFError, KeyboardInterrupt):
                self._save_and_exit()
                break

            if not user_input:
                continue

            # Handle commands
            if user_input.startswith("/"):
                self._handle_command(user_input)
                continue

            # The Orchestrator merges a clarification reply with the request it
            # answers; it owns `pending_question`, so doing it here as well
            # would prepend the requirement twice.
            # Process natural language request
            self._process_request(user_input)

    def run_single(self, request: str, output_path: str | None = None):
        """Single-shot mode: process one request and exit."""
        if not self._ensure_provider():
            self.console.print(
                "[error]No LLM provider configured. "
                "Run 'seatunnel --init' first.[/error]"
            )
            return
        self._check_env()
        result = self._process_request(request)
        if result and result.get("config") and output_path:
            self._save_config(output_path)

    def _check_env(self) -> bool:
        """Check required environment variables and provider status.

        Returns True if credentials are valid and the CLI is ready to use.
        Returns False if credentials are missing — caller should block.
        """
        provider = self.client
        provider_name = provider.provider_name
        creds_ok = True

        self.console.print(f"  Provider: [bold]{provider_name}[/bold]", style="info")

        # Provider-specific credential checks (never log actual key values)
        if provider_name == "bedrock":
            region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
            if not region:
                self.console.print(
                    "[warning]Warning: AWS_REGION not set. Defaulting to us-east-1[/warning]"
                )
            try:
                import boto3
                sts = boto3.client("sts")
                identity = sts.get_caller_identity()
                self.console.print(f"  AWS Account: [bold]{identity.get('Account', 'unknown')}[/bold]", style="info")
            except Exception:
                creds_ok = False
                self.console.print(
                    "[error]AWS credentials not configured. "
                    "Set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY or configure AWS CLI.[/error]"
                )
        elif provider_name == "anthropic":
            if os.environ.get("ANTHROPIC_API_KEY"):
                self.console.print("  API key:  [bold green]configured[/bold green]", style="info")
            else:
                creds_ok = False
                self.console.print("[error]ANTHROPIC_API_KEY not set.[/error]")
        elif provider_name == "openai":
            if os.environ.get("OPENAI_API_KEY"):
                self.console.print("  API key:  [bold green]configured[/bold green]", style="info")
            else:
                creds_ok = False
                self.console.print("[error]OPENAI_API_KEY not set.[/error]")
            base_url = os.environ.get("OPENAI_BASE_URL")
            if base_url:
                self.console.print(f"  Base URL: [bold]{base_url}[/bold]", style="info")
        elif provider_name == "orcarouter":
            if os.environ.get("ORCAROUTER_API_KEY"):
                self.console.print("  API key:  [bold green]configured[/bold green]", style="info")
            else:
                creds_ok = False
                self.console.print("[error]ORCAROUTER_API_KEY not set.[/error]")
            self.console.print(
                "  Base URL: [bold]https://api.orcarouter.ai/v1[/bold]", style="info"
            )

        self.console.print(f"  Model: [bold]{provider.model_id}[/bold]", style="info")
        self.console.print(f"  Fast model: [bold]{provider.fast_model_id}[/bold]", style="info")
        self.console.print(
            "  [dim]Credentials are never logged or included in generated configs.[/dim]"
        )

        # Check SeaTunnel engine connection
        from .connectors import _check_engine, _ENGINE_API_BASE
        from .agents import _find_seatunnel_sh
        if _check_engine():
            self.console.print(f"  Engine: [bold green]connected[/bold green] ({_ENGINE_API_BASE})", style="info")
            self.console.print("  Mode:   [bold]cluster[/bold] (REST API available — live connector metadata)", style="info")
        else:
            self.console.print(
                f"  Engine: [bold yellow]offline[/bold yellow] ({_ENGINE_API_BASE}) — using runtime metadata",
                style="info",
            )
            self.console.print(
                "  [dim]Tip: Start SeaTunnel server (seatunnel-server.sh) for live metadata & dry-run[/dim]"
            )

        sh_path = _find_seatunnel_sh()
        if sh_path:
            self.console.print(f"  CLI:    [bold green]found[/bold green] ({sh_path})", style="info")
        else:
            self.console.print(
                "  CLI:    [bold yellow]not found[/bold yellow] — set SEATUNNEL_HOME for /run and /check",
                style="info",
            )

        # Runtime metadata status
        from .connectors import _load_runtime_metadata
        runtime_meta = _load_runtime_metadata()
        if runtime_meta:
            self.console.print(
                f"  Metadata: [bold green]{len(runtime_meta)} entries[/bold green] "
                f"(runtime JSON — 100% accurate)",
                style="info",
            )
        else:
            self.console.print(
                "  Metadata: [bold yellow]not found[/bold yellow] — "
                "using built-in defaults for common connectors",
                style="info",
            )

        self.console.print()
        return creds_ok

    def _process_request(self, user_input: str) -> dict | None:
        """Process a natural language request through the agent pipeline."""
        self.console.print()
        self._stream_buffer = ""
        self._stream_mode = None
        self._streamed_chat = False
        start_time = time.time()

        try:
            result = self.orchestrator.process_user_input(user_input)
        except Exception as e:
            self._stop_live()
            self.console.print(f"\n[error]Error: {format_llm_error(e)}[/error]")
            import traceback
            self.console.print(f"[dim]{traceback.format_exc()}[/dim]")
            return None

        self._stop_live()

        # Auto-save session and maybe extract memories
        if result and result.get("config"):
            self.last_config = result["config"]
        self.session_manager.save_session(
            self.orchestrator.conversation_history,
            last_config=self.last_config,
        )
        self._interaction_count += 1
        self._maybe_extract_memories(result)

        elapsed = time.time() - start_time

        if result["type"] == "question":
            # Store original request so next user input gets merged with it
            self._pending_request = user_input
            self.console.print()
            self.console.print(
                Panel(
                    result["content"],
                    title="🤔 Clarification needed",
                    border_style="yellow",
                    padding=(1, 2),
                )
            )
            return result

        elif result["type"] == "config":
            config = result["config"]
            explanation = result.get("explanation", "")
            # Set when the repair budget ran out with the config still failing
            # validation -- most often an engine `--check` rejection. It is
            # still handed over, because a config needing one edit beats
            # nothing, but it must not be presented as a finished one.
            validation_failure = result.get("validation_failure")

            self.console.print()
            self.console.print(
                Panel(
                    Syntax(config, "properties", theme="monokai", line_numbers=True),
                    title=(
                        "⚠ Generated SeaTunnel Config (did not pass validation)"
                        if validation_failure
                        else "📋 Generated SeaTunnel Config"
                    ),
                    border_style="yellow" if validation_failure else "green",
                    padding=(1, 2),
                )
            )

            if validation_failure:
                self.console.print()
                self.console.print(
                    Panel(
                        # The diagnostic is data, not markup -- it can come from a
                        # config option/path name or quoted invalid input and may
                        # contain brackets. Rendered as a plain str, Console would
                        # parse it as Rich markup: a lowercase tag like [endpoint]
                        # is silently dropped, and an unmatched closing tag like
                        # [/opt/seatunnel/conf] raises MarkupError, so the panel
                        # built to show the failure could hide it or crash instead.
                        Text(validation_failure),
                        title="⚠ Unresolved validation failure",
                        border_style="yellow",
                        padding=(1, 2),
                    )
                )

            if explanation:
                self.console.print()
                self.console.print(
                    Panel(
                        Markdown(explanation),
                        title="💡 Explanation",
                        border_style="cyan",
                        padding=(1, 2),
                    )
                )

            dryrun = result.get("dry_run")
            if dryrun:
                if dryrun["valid"]:
                    self.console.print("  Dry-run: [bold green]PASSED[/bold green]", style="info")
                else:
                    self.console.print(
                        "  Dry-run: [bold yellow]PARTIAL[/bold yellow] — use /check for details",
                        style="info",
                    )

            saved_path = self._auto_save_config()
            self.console.print(f"\n  [dim]Generated in {elapsed:.1f}s[/dim]")
            if saved_path:
                self.console.print(f"  Config saved to: [bold]{saved_path}[/bold]", style="success")
            self.console.print()
            self.console.print("  [bold][1][/bold] /save <path> — Save to custom path")
            self.console.print("  [bold][2][/bold] /check       — Dry-run validate")
            self.console.print("  [bold][3][/bold] /run         — Execute with SeaTunnel")
            self.console.print("  [bold][4][/bold] Continue chatting to modify")
            return result

        elif result["type"] == "chat":
            if not self._streamed_chat:
                self.console.print()
                self.console.print(
                    Panel(
                        Markdown(result["content"]),
                        title="🐬 SeaTunnel",
                        border_style="cyan",
                        padding=(1, 2),
                    )
                )
            self.console.print(f"  [dim]{elapsed:.1f}s[/dim]")
            return result

        elif result["type"] == "error":
            self.console.print(f"\n[error]{result['content']}[/error]")
            return result

        return None

    def _handle_command(self, cmd: str):
        """Handle CLI commands."""
        parts = cmd.split(maxsplit=1)
        command = parts[0].lower()
        arg = parts[1] if len(parts) > 1 else ""

        if command == "/quit" or command == "/exit":
            self._save_and_exit()
            sys.exit(0)

        elif command == "/help":
            self.console.print(Panel(WELCOME, border_style="cyan", padding=(1, 2)))

        elif command == "/clear":
            self.session_manager.save_session(
                self.orchestrator.conversation_history, last_config=self.last_config
            )
            self.orchestrator.conversation_history.clear()
            self.last_config = None
            self._pending_request = None
            self.session_manager.new_session()
            self.console.print("  Cleared. New session started.", style="info")

        elif command == "/save":
            path = arg.strip() or "seatunnel_job.conf"
            self._save_config(path)

        elif command == "/run":
            self._run_config()

        elif command == "/check":
            self._check_config()

        elif command == "/connectors":
            from .connectors import list_connector_names
            names = list_connector_names()
            self.console.print("\n[heading]Available Connectors:[/heading]")
            self.console.print(f"  [bold]Sources:[/bold] {', '.join(names['sources'])}")
            self.console.print(f"  [bold]Sinks:[/bold]   {', '.join(names['sinks'])}")
            self.console.print(f"  [bold]Transforms:[/bold] {', '.join(names['transforms'])}")
            self.console.print("  Transform option rules and value constraints are supported during generation.")

        elif command == "/config":
            self._cmd_config(arg.strip())

        elif command == "/sessions":
            self._cmd_sessions()

        elif command == "/resume":
            self._cmd_resume(arg.strip())

        elif command == "/new":
            self._cmd_new_session()

        elif command == "/memory":
            self._cmd_memory()

        elif command == "/remember":
            self._cmd_remember(arg.strip())

        elif command == "/forget":
            self._cmd_forget(arg.strip())

        else:
            self.console.print(f"  Unknown command: {command}. Type /help for help.", style="warning")

    _CONFIG_HEADER = """\
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Generated by SeaTunnel CLI
#

"""

    def _auto_save_config(self) -> str | None:
        """Auto-save config to default location after generation. Returns saved path."""
        if not self.last_config:
            return None
        default_path = self.history_dir / "last_job.conf"
        try:
            with open(default_path, "w") as f:
                f.write(self._CONFIG_HEADER + self.last_config + "\n")
            return str(default_path)
        except Exception:
            return None

    def _save_config(self, path: str):
        """Save last generated config to a user-specified path."""
        if not self.last_config:
            self.console.print("  No config to save. Generate one first.", style="warning")
            return

        path = os.path.expanduser(path)
        try:
            with open(path, "w") as f:
                f.write(self._CONFIG_HEADER + self.last_config + "\n")
            self.console.print(f"  Config saved to: [bold]{path}[/bold]", style="success")
        except Exception as e:
            self.console.print(f"  Failed to save: {e}", style="error")

    def _check_config(self):
        """Dry-run validate last generated config, auto-fix on failure."""
        if not self.last_config:
            self.console.print("  No config to check. Generate one first.", style="warning")
            return

        from .agents import dry_run_config

        self.console.print("\n  Running dry-run validation...", style="info")
        result = dry_run_config(self.last_config)

        # Phase 1 result
        phase1 = result["phase1_local"]
        if phase1.startswith("VALID"):
            if "WARNING:" in phase1:
                self.console.print(
                    "  [1] Local validation: [bold green]PASS[/bold green] "
                    "[yellow](with warnings)[/yellow]",
                    style="info",
                )
                for line in phase1.splitlines():
                    if line.startswith("WARNING:"):
                        self.console.print(f"      {line}", style="warning")
            else:
                self.console.print(
                    "  [1] Local validation: [bold green]PASS[/bold green]",
                    style="info",
                )
        else:
            self.console.print("  [1] Local validation: [bold red]FAIL[/bold red]", style="error")
            self.console.print(f"      {phase1}", style="error")

        # Phase 2 result
        phase2 = result["phase2_check"]
        if phase2 is None:
            self.console.print(
                "  [2] Engine --check:   [bold yellow]SKIPPED[/bold yellow] (seatunnel.sh not found)",
                style="info",
            )
        elif phase2 == "PASS":
            self.console.print("  [2] Engine --check:   [bold green]PASS[/bold green]", style="info")
        else:
            # Label by what the verdict actually is. Only "FAIL:" is the engine
            # rejecting the config; a TIMEOUT or an ERROR means the check never
            # produced a verdict, and calling those FAIL is the exact confusion
            # `_engine_rejection` exists to avoid.
            engine_rejected = phase2.startswith("FAIL:")
            if engine_rejected:
                label = "[bold red]FAIL[/bold red]"
            elif phase2.startswith("TIMEOUT"):
                label = "[bold yellow]TIMEOUT[/bold yellow] (no verdict)"
            else:
                label = "[bold yellow]ERROR[/bold yellow] (did not run)"
            self.console.print(f"  [2] Engine --check:   {label}", style="info")
            # Text(), not a plain str: this is engine stderr, and Console parses
            # a bare string as Rich markup. A diagnostic holding [endpoint]
            # loses that text and one holding [/opt/seatunnel/conf] raises
            # MarkupError -- and command dispatch has no try/except around it,
            # so that would take down the REPL.
            self.console.print(Text(f"      {phase2}"), style="error")

        # Overall
        self.console.print()
        if result["valid"]:
            self.console.print(
                Panel("Config is ready to execute.", title="Dry-run PASSED", border_style="green")
            )
            return

        # Something is only worth diagnosing if a gate actually produced an
        # error to work from: local validation finding real problems, or the
        # engine rejecting the config. A TIMEOUT or an ERROR means no gate
        # reached a verdict, so there is nothing to repair from.
        local_failed = not phase1.startswith("VALID")
        engine_rejected = phase2 is not None and phase2.startswith("FAIL:")
        diagnosable = local_failed or engine_rejected

        self.console.print(
            Panel(
                Text(result["summary"]),
                title=("Dry-run Issues Found" if diagnosable
                       else "Dry-run Incomplete"),
                border_style="red" if diagnosable else "yellow",
            )
        )
        if not diagnosable:
            # Nothing evaluated this config, so there is no error text to
            # repair from. Diagnosing anyway spends an LLM round on empty
            # input and can hand back a gratuitously rewritten config -- the
            # same invariant the generation path already honours.
            self.console.print(
                "  No gate reached a verdict, so the config was not diagnosed.",
                style="warning",
            )
            return
        self._show_error_and_diagnose(result["summary"])

    def _run_config(self):
        """Execute config with SeaTunnel engine (REST API or CLI fallback).

        SECURITY: Always requires explicit user confirmation before execution.
        This prevents accidental writes to production databases.
        """
        if not self.last_config:
            self.console.print("  No config to run. Generate one first.", style="warning")
            return

        from .connectors import _check_engine, _ENGINE_API_BASE

        # Local seatunnel.sh inherits this shell, so unset placeholders block.
        # REST leaves them for the engine process and only warns at confirmation.
        submit_via_rest = _check_engine()
        action, env_lines = classify_run_env(
            self.last_config, submit_via_rest=submit_via_rest
        )
        if action == "block":
            self.console.print()
            self.console.print(
                "[error]Cannot /run: required environment variables are not set "
                "in the current shell.[/error]"
            )
            for line in env_lines:
                self.console.print(f"  {line}", style="error")
            self.console.print(
                "  Export the variables above, then retry /run. "
                "Use /check to validate structure without requiring exports.",
                style="info",
            )
            return

        # ── Security: mandatory confirmation before execution ──
        confirm_body = (
            "[bold yellow]⚠️  You are about to execute a SeaTunnel job.[/bold yellow]\n\n"
            "This will read from SOURCE systems and write to SINK systems.\n"
            "Make sure the config targets the correct environment (dev/staging/prod)."
        )
        if action == "warn":
            confirm_body += (
                "\n\n[yellow]Unset ${ENV} placeholders will be sent to the engine "
                "as-is. The engine resolves them from its own environment, not "
                "this shell. Export them on the engine if they are not already "
                "set.[/yellow]\n"
                + escape("\n".join(env_lines))
            )
        self.console.print()
        self.console.print(
            Panel(
                confirm_body,
                border_style="yellow",
                padding=(1, 2),
            )
        )

        # Show config summary: extract source/sink connector names
        config_preview = self.last_config[:1500]
        connectors = []
        for line in config_preview.split("\n"):
            stripped = line.strip()
            # Match connector block openings like "  Jdbc {" or "  S3File {"
            if stripped and stripped.endswith("{") and not stripped.startswith("#"):
                name = stripped.rstrip(" {").strip()
                if name and name not in ("env", "source", "sink", "transform") and not name.startswith("//"):
                    connectors.append(name)

        if submit_via_rest:
            target = f"REST API → {_ENGINE_API_BASE}"
        else:
            target = "Local CLI (seatunnel.sh -e local)"

        self.console.print(f"  Target:     [bold]{target}[/bold]")
        if connectors:
            self.console.print(f"  Connectors: [bold]{' → '.join(connectors)}[/bold]")

        try:
            confirm = pt_prompt(
                "\n  Type 'yes' to execute, anything else to cancel: ",
            ).strip().lower()
        except (EOFError, KeyboardInterrupt):
            confirm = ""

        if confirm != "yes":
            self.console.print("  Execution cancelled.", style="info")
            return

        # Prefer REST API submission for better feedback
        if submit_via_rest:
            self._run_via_rest_api(_ENGINE_API_BASE)
            return

        # Fallback to CLI
        self._run_via_cli()

    def _run_via_rest_api(self, api_base: str):
        """Submit job via REST API and poll status."""
        self.console.print("  Submitting job via REST API...", style="info")
        try:
            body = rest.request_json(
                f"{api_base}/submit-job?format=hocon",
                method="POST",
                data=self.last_config.encode("utf-8"),
                headers={"Content-Type": "text/plain"},
                timeout=30,
            )
            job_id = body.get("jobId")
            job_name = body.get("jobName", "")
            self.console.print(f"  Job submitted: [bold]{job_id}[/bold] ({job_name})", style="success")
        except rest.RestError as e:
            self.console.print(f"  [error]Submit failed ({e.status}):[/error]")
            self._show_error_and_diagnose(e.body)
            return
        except Exception as e:
            self.console.print(f"  [error]Submit failed: {e}[/error]")
            return

        # Poll job status
        self._poll_job_status(api_base, str(job_id))

    def _poll_job_status(self, api_base: str, job_id: str):
        """Poll job status until terminal state, then show results."""
        terminal_states = {"FINISHED", "CANCELED", "FAILED"}
        self.console.print("  Waiting for job to complete...", style="info")

        poll_interval = 2
        max_polls = 150  # 5 minutes max
        last_status = ""
        missing_response_seen = False

        for _ in range(max_polls):
            time.sleep(poll_interval)
            try:
                info = rest.request_json(f"{api_base}/job-info/{job_id}", timeout=10)

                if isinstance(info, dict) and info.get("found") is False:
                    self.console.print(
                        f"  [error]Job {job_id} is no longer present in the cluster's running "
                        f"or finished-job maps.[/error] Check the master logs; it may have been "
                        f"removed by a master restart without persisted state, or expired from "
                        f"the finished-job history."
                    )
                    return

                status = info.get("jobStatus") if isinstance(info, dict) else None
                if not isinstance(status, str) or not status.strip():
                    # A status-less 200 can be a transient master failover on older
                    # servers, so tolerate one before declaring the job unknown.
                    if not missing_response_seen:
                        missing_response_seen = True
                        continue
                    self.console.print(
                        f"  [error]The engine returned no job status for job {job_id} twice."
                        f"[/error] This looks like a response-shape or master-failover problem; "
                        f"retry the command or check the master logs."
                    )
                    return

                missing_response_seen = False
                status = status.strip()
                if status != last_status:
                    last_status = status
                    self.console.print(f"  Status: [bold]{status}[/bold]", style="info")

                if status in terminal_states:
                    self._show_job_result(info)
                    return
            except Exception:
                pass

        self.console.print(
            f"  [warning]Polling timeout. Check job status manually: GET {api_base}/job-info/{job_id}[/warning]"
        )

    def _show_job_result(self, job_info: dict):
        """Display final job result and feed errors back to LLM context."""
        status = job_info.get("jobStatus", "UNKNOWN")
        error_msg = job_info.get("errorMsg", "")
        metrics = job_info.get("metrics", {})

        if status == "FINISHED":
            summary_parts = []
            for key in ("TableSourceReceivedCount", "TableSinkWriteCount"):
                if key in metrics:
                    summary_parts.append(f"{key}={metrics[key]}")
            metrics_text = ", ".join(summary_parts) if summary_parts else "no metrics"
            self.console.print(
                Panel(
                    f"Job completed successfully.\n{metrics_text}",
                    title="Job FINISHED",
                    border_style="green",
                )
            )
        elif status == "CANCELED":
            self.console.print(
                Panel("Job was canceled.", title="Job CANCELED", border_style="yellow")
            )
        elif status == "FAILED":
            self.console.print(
                Panel(
                    error_msg[:2000] if error_msg else "Unknown error",
                    title="Job FAILED",
                    border_style="red",
                )
            )
            if error_msg:
                self._show_error_and_diagnose(error_msg)

    def _show_error_and_diagnose(self, error_text: str):
        """Diagnose error and directly patch the existing config, with conversation memory."""
        from .memory import redact_credentials
        parsed, excerpt = _build_failure_report(error_text)
        if parsed.code or parsed.exception:
            self.console.print(f"  Root cause: {parsed.headline()}", style="info")
        self.console.print("  Diagnosing and fixing config...", style="info")

        repair_system = (
            "You are a SeaTunnel config repair expert.\n"
            "The user's job failed. You have the full conversation history for context.\n"
            "Your job:\n"
            "1. Analyze the root cause (brief, 1-3 lines)\n"
            "2. Fix the config — patch it, do NOT rewrite from scratch\n"
            "3. Return the fixed config in a ```hocon block\n"
            "4. After the config block, explain what you changed in a ## Changes section\n\n"
            "CRITICAL RULES:\n"
            "- Keep ALL existing config values. Only add/change the minimum needed to fix the error.\n"
            "- NEVER put sink-only options (schema_save_mode, data_save_mode, generate_sink_sql) on a source.\n"
            "- NEVER put source-only options (partition_num, fetch_size) on a sink.\n"
            "- S3 credential keys use DASHES: fs.s3a.access-key (NOT fs.s3a.access.key)\n"
            "- NEVER hardcode passwords/secrets/keys — ALWAYS use ${ENV_VAR} placeholders for credentials.\n"
            "- If the error is about missing credentials, use ${ENV_VAR} placeholders and LIST them in the Changes section.\n"
        )
        # Security: replace credential values with ${PLACEHOLDER} before sending to LLM.
        # We keep a mapping so we can restore original values after LLM returns.
        safe_config, cred_map = _replace_creds_with_placeholders(
            self.last_config
        ) if self.last_config else ("", {})
        safe_error = redact_credentials(excerpt)
        # The parsed fields come from the whole trace, so they survive even when
        # the excerpt below had to drop frames. Stating them separately also stops
        # the model from having to re-derive the error code from the raw text.
        # They are redacted as well: they are cut from that same trace, so a
        # root_cause line can carry a JDBC URL with a password in it. "signature"
        # is dropped because it is an internal dedupe key, not a diagnosis.
        facts = "\n".join(
            f"- {k}: {redact_credentials(str(v))}"
            for k, v in parsed.as_dict().items()
            if k != "signature"
        )
        repair_msg = (
            f"Job execution failed.\n\n"
            f"Parsed failure:\n{facts}\n\n"
            f"Raw error:\n\n```\n{safe_error}\n```\n\n"
            f"The config that failed:\n```hocon\n{safe_config}\n```\n\n"
            f"Fix this config. Only change what's needed to resolve the error."
        )

        history = self.orchestrator.conversation_history
        history.append({"role": "user", "content": [{"text": repair_msg}]})

        try:
            response = self.client.chat(
                messages=history,
                system=repair_system,
                temperature=0.1,
                max_tokens=4096,
            )
            reply_text = self.client.extract_text(response)

            history.append({
                "role": "assistant",
                "content": [{"text": reply_text}],
            })

            from .agents import Orchestrator
            parsed = Orchestrator._parse_config_response(reply_text)
            fixed_config = parsed.get("config")
            explanation = parsed.get("explanation", "")

            # Restore original credential values that LLM preserved as ${PLACEHOLDER}
            if fixed_config and cred_map:
                fixed_config = _restore_creds_from_placeholders(fixed_config, cred_map)

            if fixed_config and fixed_config != self.last_config:
                self.last_config = fixed_config
                self.console.print()
                self.console.print(
                    Panel(
                        Syntax(fixed_config, "properties", theme="monokai", line_numbers=True),
                        title="🔧 Fixed Config",
                        border_style="green",
                        padding=(1, 2),
                    )
                )
                if explanation:
                    self.console.print(
                        Panel(Markdown(explanation), title="Changes", border_style="cyan", padding=(1, 2))
                    )
                saved_path = self._auto_save_config()
                if saved_path:
                    self.console.print(f"  Config saved to: [bold]{saved_path}[/bold]", style="success")
                self.console.print(
                    "  Use [bold]/check[/bold] to validate, then [bold]/run[/bold] to retry.",
                    style="info",
                )
            else:
                self.console.print()
                self.console.print(
                    Panel(Markdown(reply_text), title="🔍 Diagnosis", border_style="yellow", padding=(1, 2))
                )
        except Exception as e:
            self.console.print(f"  [warning]Diagnosis failed: {e}[/warning]")

    def _run_via_cli(self):
        """Execute config via seatunnel.sh CLI with output capture."""
        import subprocess

        tmp_path = self.history_dir / "last_job.conf"
        with open(tmp_path, "w") as f:
            f.write(self.last_config + "\n")

        from .agents import _find_seatunnel_sh
        sh_path = _find_seatunnel_sh()

        if not sh_path:
            self.console.print(
                f"  [warning]SeaTunnel not found.[/warning]\n"
                f"  Set SEATUNNEL_HOME or start the engine for REST API mode.\n"
                f"  Manual run: [bold]sh bin/seatunnel.sh --config {tmp_path} -e local[/bold]"
            )
            return

        cmd = ["sh", sh_path, "--config", str(tmp_path), "-e", "local"]
        self.console.print(f"  Running: [bold]{' '.join(cmd)}[/bold]", style="info")

        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=300,
            )

            if proc.stdout:
                stdout_tail = proc.stdout[-3000:]
                self.console.print(Panel(stdout_tail, title="Output", border_style="dim"))

            if proc.returncode == 0:
                self.console.print(
                    Panel("Job completed successfully.", title="Job FINISHED", border_style="green")
                )
            else:
                stderr_tail = proc.stderr[-3000:] if proc.stderr else "No error output"
                self.console.print(
                    Panel(stderr_tail, title=f"Job FAILED (exit code {proc.returncode})", border_style="red")
                )
                self._show_error_and_diagnose(stderr_tail)

        except subprocess.TimeoutExpired:
            self.console.print("  [warning]Job timed out (5 min). It may still be running.[/warning]")
        except Exception as e:
            self.console.print(f"  [error]Failed to execute: {e}[/error]")


_SEVERITY_STYLE = {"error": "error", "warning": "warning", "info": "info"}

# The engine parses a job id as a decimal long, so anything else can only be a
# typo or a mangled copy-paste. Catching it here turns "1/2" -- which would
# otherwise be sent as the URL path `/job-info/1/2` and come back as a 404 --
# into a message that names the actual problem.
# `\Z`, not `$`: `$` also matches just before a trailing newline, so a job
# id pasted with the newline still got interpolated into the URL path.
_JOB_ID_RE = re.compile(r"-?\d+\Z")

# An engine error body is bounded only by rest.MAX_RESPONSE_BYTES (8 MiB).
# That is the right limit for a response being parsed; it is the wrong amount
# of text to print into someone's terminal, so the printed form is clipped.
_ERROR_BODY_MAX_CHARS = 2000


def _clip(text: str, limit: int = _ERROR_BODY_MAX_CHARS) -> str:
    """Shorten engine-supplied text for display, saying so when it is cut."""
    return text if len(text) <= limit else f"{text[:limit]}... [{len(text)} chars total]"


def run_diagnose(job_id: str, console: Console) -> int:
    """Explain one job's current state from ``/job-info``. Returns an exit code.

    Deliberately model-free. Every line printed here is derived from a field
    the engine publishes, so this works with no API key, no provider configured
    and no network beyond the cluster -- which is exactly the situation someone
    is in when a job is stuck in production and they want an answer now.

    It is also read-only: GETs only, no submit, no stop, no savepoint. That is
    what makes it safe to point at a live production job.
    """
    from .connectors import _ENGINE_API_BASE
    from .diagnostics.checkpoints import diagnose_checkpoints
    from .diagnostics.jobs import as_int, diagnose_job, is_non_terminal, sort_findings
    from .diagnostics.realtime import diagnose_realtime
    from .memory import redact_credentials

    if not _JOB_ID_RE.match(job_id):
        console.print(
            f"[error]{escape(job_id)} is not a job id.[/error] A SeaTunnel job id is a "
            f"decimal number, as printed on submit and listed by /running-jobs."
        )
        return 1

    url = f"{_ENGINE_API_BASE}/job-info/{job_id}"
    try:
        job_info = rest.request_json(url, timeout=10)
    except rest.RestError as e:
        # A 404 here is the single most likely mistake (wrong id, a job old
        # enough to have been evicted from the finished-job history, or the
        # base URL pointing at a port that does not serve the v2 REST API), so
        # it is worth separating from a cluster that is not answering at all.
        if e.status == 404:
            console.print(
                f"[error]No job {escape(job_id)} at {escape(_ENGINE_API_BASE)}.[/error] It may "
                f"have been evicted from the finished-job history, or the id may be wrong. "
                f"If the cluster is elsewhere, set SEATUNNEL_API_BASE to its REST address "
                f"(the Jetty HTTP port, 8080 in the packaged config -- not the member port 5801)."
            )
        else:
            # Redacted and capped for the same reasons the finding lines are:
            # the engine body can quote a JDBC URL with a password, and
            # rest.py only bounds it at MAX_RESPONSE_BYTES (8 MiB), which is
            # far more than anyone wants pasted into a terminal.
            console.print(
                f"[error]Could not read job {escape(job_id)} ({e.status}):[/error] "
                f"{escape(_clip(redact_credentials(str(e.body))))}"
            )
        return 1
    except Exception as e:
        console.print(
            f"[error]Could not reach the engine at {escape(_ENGINE_API_BASE)}:[/error] "
            f"{escape(str(e))}\n"
            f"Set SEATUNNEL_API_BASE if the REST API is on another host or port."
        )
        return 1

    # The engine does not 404 for an id it does not know: JobInfoService falls
    # through to `{"jobId": "<id>"}` with status 200 when the job is in
    # neither the running-job map nor the finished-job state. Without this
    # check that response reaches the rules as a job with no status, nothing
    # matches, and the output reads "Nothing to report" -- i.e. "your job is
    # fine" about a job that does not exist. A non-object body (a bare `null`
    # or a list from a proxy) is the same situation and is caught here too,
    # before anything calls .get() on it. Newer servers mark the same case
    # explicitly with `found: false`.
    if isinstance(job_info, dict) and job_info.get("found") is False:
        console.print(
            f"[error]No job {escape(job_id)} on the cluster at "
            f"{escape(_ENGINE_API_BASE)}.[/error] The engine marked it as unknown: "
            f"either the id is wrong, or the job has been evicted from the "
            f"finished-job history."
        )
        return 1

    status = job_info.get("jobStatus") if isinstance(job_info, dict) else None
    if not isinstance(status, str) or not status.strip():
        console.print(
            f"[error]No job {escape(job_id)} on the cluster at "
            f"{escape(_ENGINE_API_BASE)}.[/error] The engine returned no status for it, "
            f"which means the id is unknown there: either it is wrong, or the job has "
            f"been evicted from the finished-job history."
        )
        return 1
    status = status.strip()

    name = job_info.get("jobName") or "(unnamed)"
    # escape(): the job name is chosen by whoever submitted the job, so a name
    # like "[prod] sync" would otherwise be read as a style tag and vanish.
    console.print(
        f"Job [bold]{escape(job_id)}[/bold] {escape(str(name))} "
        f"— [bold]{escape(status)}[/bold]"
    )

    # The `diagnostics` block carries the restore counters and state
    # timestamps, so the crash-loop and stuck-state rules are built entirely
    # on it. When it is missing those rules have no input, and saying nothing
    # would present "no data" as "no problem".
    #
    # Only while the job can still move, though: the engine builds the block
    # for a job the master coordinates, so for a finished or cancelled job its
    # absence is expected and the notice would be noise.
    diagnostics_present = isinstance(job_info.get("diagnostics"), dict)
    live_job = is_non_terminal(status)
    # `generatedAt` is stamped by the master when it builds the response, so
    # it is a usable "now" for both rule sets. None means fall back to the
    # local clock inside each.
    engine_now_ms = None
    if diagnostics_present:
        generated_at = as_int(job_info["diagnostics"].get("generatedAt"))
        engine_now_ms = generated_at if generated_at and generated_at > 0 else None
    if live_job and not diagnostics_present:
        console.print(
            "  Restart counts and state ages were not available in this response, "
            "so the crash-loop and stuck-state checks did not run (the master may "
            "not be serving diagnostics for this job).",
            style="info",
        )

    findings = diagnose_job(job_info)

    # Checkpoint history answers "why did it get slower", which job-info alone
    # cannot. It is fetched best-effort on purpose: an older engine has no
    # such endpoint and a cluster with the monitor service off returns nothing
    # useful, and in neither case should a working diagnosis turn into a
    # failure. Whatever job-info gave us is still worth printing.
    try:
        checkpoints = rest.request_json(
            f"{_ENGINE_API_BASE}/jobs/checkpoints/{job_id}", timeout=10
        )
    except Exception as e:
        checkpoints = None
        logger.debug("Checkpoint overview for job %s unavailable: %s", job_id, e)

    # A 200 is not the same as data. When the monitor service is off, or has
    # nothing recorded for the job yet, CheckpointMonitorRestService answers
    # 200 with only {"jobId": ...} and no `pipelines` -- no exception to catch.
    # Both that and a failed request leave the slowdown rules with no input,
    # and staying silent would let the output end on "Nothing to report",
    # which reads as "the job is fine".
    checkpoints_usable = isinstance(checkpoints, dict) and isinstance(
        checkpoints.get("pipelines"), list
    )
    if live_job and not checkpoints_usable:
        console.print(
            "  No checkpoint history for this job, so the slowdown checks did not run "
            "(the cluster may predate the endpoint, its monitor service may be off, or "
            "the job may not have checkpointed yet).",
            style="info",
        )
    if checkpoints_usable:
        # The engine's own clock, from the /job-info response fetched a moment
        # ago: diagnostics.generatedAt is stamped at response time, so the
        # checkpoint ages are computed in the same clock as the timestamps
        # they are subtracted from.
        findings = sort_findings(
            findings + diagnose_checkpoints(checkpoints, now_ms=engine_now_ms)
        )

    # Completed jobs no longer have a realtime store. Optional metric failures
    # must not discard job/checkpoint evidence or construct an LLM provider.
    if status.upper() == "RUNNING":
        try:
            metric_base = f"{_ENGINE_API_BASE}/metrics/realtime/jobs/{job_id}"
            edges = rest.request_json(f"{metric_base}/edges?windowMs=180000", timeout=10)
            vertices = rest.request_json(f"{metric_base}/vertices?windowMs=180000", timeout=10)
        except Exception as e:
            edges, vertices = None, None
            logger.debug("Realtime metrics for job %s unavailable: %s", job_id, e)
        findings = sort_findings(findings + diagnose_realtime(edges, vertices))

    if not findings:
        # Only claim a clean bill of health when the rules actually had their
        # input; otherwise the notices above are the whole story.
        inputs_complete = not live_job or (diagnostics_present and checkpoints_usable)
        if inputs_complete:
            console.print("  Nothing to report: no rule matched this job's state.", style="info")
        return 0

    for finding in findings:
        # The error message can carry a JDBC URL with a password, and a
        # finding quotes it, so redact on the way out even though nothing is
        # being sent anywhere -- terminal output gets pasted into issues.
        #
        # markup=False because the finding text is data, not markup. Three
        # reasons it matters: `render()` prefixes "[error]", and "error" is a
        # style name in THEME, so rich would consume the prefix as a style tag
        # and the severity would reach the user by colour alone -- invisible in
        # a pipe, in CI, or under NO_COLOR. An engine message containing
        # "ErrorDescription:[master is down]" would lose the bracketed part.
        # And a fragment that looks like a closing tag, such as a path in
        # "[/data/x.csv]", raises MarkupError -- crashing the one command
        # someone runs when a job is already broken.
        console.print(
            f"  {redact_credentials(finding.render())}",
            style=_SEVERITY_STYLE.get(finding.severity, "info"),
            markup=False,
        )
    # Only a terminal failure is an error for the shell. A stuck or
    # crash-looping job is a live job, and reporting it as a command failure
    # would break `seatunnel --diagnose x && ...` for a job that is merely slow.
    return 1 if status == "FAILED" else 0


def main():
    """Entry point for seatunnel CLI."""
    parser = argparse.ArgumentParser(
        prog="seatunnel",
        description="SeaTunnel CLI - Generate Apache SeaTunnel configs with natural language",
    )
    parser.add_argument(
        "-V", "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "request",
        nargs="?",
        help='Natural language request (e.g., "Sync MySQL users table to S3 Parquet")',
    )
    parser.add_argument(
        "-o", "--output",
        help="Output file path for generated config",
    )
    parser.add_argument(
        "--provider",
        choices=["bedrock", "bedrock-mantle", "anthropic", "openai", "orcarouter"],
        help="LLM provider (overrides AI_PROVIDER env var and config.json)",
    )
    parser.add_argument(
        "--model",
        help="Override primary model ID",
    )
    parser.add_argument(
        "--fast-model",
        help="Override fast/small model ID",
    )
    parser.add_argument(
        "--init",
        action="store_true",
        help="Interactive first-time setup: choose LLM provider and save config",
    )
    parser.add_argument(
        "--diagnose",
        metavar="JOB_ID",
        help="Explain the current state of a job on the cluster and exit. "
             "Read-only and model-free: needs no API key, only a reachable "
             "engine REST API (see SEATUNNEL_API_BASE).",
    )
    parser.add_argument(
        "--export-metadata",
        nargs="?",
        const="auto",
        metavar="OUTPUT_PATH",
        help="Export connector metadata via Java runtime reflection (seatunnel-metadata-export.sh). "
             "Produces 100%% accurate connector_metadata.json. "
             "If OUTPUT_PATH is omitted, writes to the CLI .data/ directory.",
    )

    args = parser.parse_args()

    # --init: interactive setup, no LLM needed
    if args.init:
        console = Console(theme=THEME)
        SeaTunnelCLI.run_init(console)
        sys.exit(0)

    # --diagnose: read-only cluster query. Handled before any provider setup
    # below, because it must work for a user who has no LLM configured at all.
    if args.diagnose:
        console = Console(theme=THEME)
        _install_secret_log_filter()
        sys.exit(run_diagnose(args.diagnose, console))

    # --export-metadata: run Java exporter, no LLM needed
    if args.export_metadata:
        from .connectors import export_runtime_metadata
        output = None if args.export_metadata == "auto" else args.export_metadata
        result = export_runtime_metadata(output)
        if result:
            print(f"Metadata exported to: {result}")
            sys.exit(0)
        else:
            print("Error: Failed to export metadata. "
                  "Make sure SEATUNNEL_HOME is set and seatunnel-metadata-export.sh is available.",
                  file=sys.stderr)
            sys.exit(1)

    # Override provider if specified via CLI flags
    if args.provider:
        os.environ["AI_PROVIDER"] = args.provider
    # Providers speaking the OpenAI protocol read OPENAI_MODEL*;
    # bedrock/anthropic read ANTHROPIC_MODEL*; orcarouter has its own.
    _OPENAI_FAMILY = ("openai", "bedrock-mantle")
    if args.model:
        provider = os.environ.get("AI_PROVIDER", "").lower()
        if provider == "orcarouter":
            os.environ["ORCAROUTER_MODEL"] = args.model
        elif provider in _OPENAI_FAMILY:
            os.environ["OPENAI_MODEL"] = args.model
        else:
            os.environ["ANTHROPIC_MODEL"] = args.model
    if args.fast_model:
        provider = os.environ.get("AI_PROVIDER", "").lower()
        if provider == "orcarouter":
            os.environ["ORCAROUTER_SMALL_FAST_MODEL"] = args.fast_model
        elif provider in _OPENAI_FAMILY:
            os.environ["OPENAI_SMALL_FAST_MODEL"] = args.fast_model
        else:
            os.environ["ANTHROPIC_SMALL_FAST_MODEL"] = args.fast_model

    console = Console(theme=THEME)

    # Install credential-redacting log filter before any provider init
    _install_secret_log_filter()

    cli = SeaTunnelCLI(console)

    if args.request:
        cli.run_single(args.request, args.output)
    else:
        cli.run_interactive()


# ─── Credential-safe logging ───

# Patterns that indicate a value is a secret and must be redacted in logs.
_SECRET_PATTERNS = re.compile(
    r'(sk-ant-[A-Za-z0-9_-]+)'       # Anthropic API key
    r'|(sk-[A-Za-z0-9_-]{20,})'       # OpenAI API key
    r'|(AKIA[A-Z0-9]{16})'            # AWS Access Key ID
    r'|([A-Za-z0-9/+=]{40,})'         # AWS Secret Key / generic long token
    r'|(api[_-]?key\s*[:=]\s*\S+)'    # key=value patterns
    r'|(password\s*[:=]\s*\S+)'
    r'|(secret\s*[:=]\s*\S+)'
    r'|(token\s*[:=]\s*\S+)',
    re.IGNORECASE,
)


class _SecretRedactFilter(logging.Filter):
    """Logging filter that redacts credentials from log messages."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.msg and isinstance(record.msg, str):
            record.msg = _SECRET_PATTERNS.sub("***REDACTED***", record.msg)
        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: _SECRET_PATTERNS.sub("***REDACTED***", str(v))
                    if isinstance(v, str) else v
                    for k, v in record.args.items()
                }
            elif isinstance(record.args, tuple):
                record.args = tuple(
                    _SECRET_PATTERNS.sub("***REDACTED***", str(a))
                    if isinstance(a, str) else a
                    for a in record.args
                )
        return True


def _install_secret_log_filter():
    """Install the secret-redacting filter on the root logger and all seatunnel_cli loggers."""
    secret_filter = _SecretRedactFilter()
    root_logger = logging.getLogger()
    root_logger.addFilter(secret_filter)
    for handler in root_logger.handlers:
        handler.addFilter(secret_filter)
    # Also cover our package loggers explicitly
    for name in ("seatunnel_cli", "seatunnel_cli.llm_provider",
                 "seatunnel_cli.agents", "seatunnel_cli.connectors",
                 "seatunnel_cli.memory"):
        pkg_logger = logging.getLogger(name)
        pkg_logger.addFilter(secret_filter)


if __name__ == "__main__":
    main()
