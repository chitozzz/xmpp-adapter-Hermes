"""
XMPP Platform Adapter for Hermes Agent.

A plugin-based gateway adapter that connects to an XMPP/Jabber server
(Snikket, Prosody, ejabberd, etc.) and relays messages to/from the Hermes
agent.  Uses slixmpp (asyncio-native) for the XMPP protocol.

Configuration in config.yaml::

    gateway:
      platforms:
        xmpp:
          enabled: true
          extra:
            jid: "bot@your-domain.com"
            password: "your-password"
            server: "your-domain.com"          # optional, auto-discovered from JID
            port: 5222
            use_tls: true
            allowed_jids: []                   # empty = allow all, or list of JIDs
            muc_nick: "hermes-bot"              # nick in MUC rooms
            home_channel: ""                   # MUC room for cron delivery

Or via environment variables (overrides config.yaml):
    XMPP_JID, XMPP_PASSWORD, XMPP_SERVER, XMPP_PORT, XMPP_USE_TLS,
    XMPP_ALLOWED_JIDS, XMPP_ALLOW_ALL_USERS, XMPP_HOME_CHANNEL, XMPP_MUC_NICK
"""

import asyncio
import logging
import os
import re
import time
from typing import Any, Dict, List, Optional, Set

from agent.secret_scope import UnscopedSecretError as _UnscopedSecretError
from agent.secret_scope import get_secret as _scoped_get_secret


def _get_scoped_secret(name, default=None):
    """Scope-aware credential read with the default-profile startup fallback."""
    try:
        val = _scoped_get_secret(name, default)
    except _UnscopedSecretError:
        val = os.getenv(name)
    return val if val is not None else default


logger = logging.getLogger(__name__)

from gateway.platforms.base import (
    BasePlatformAdapter,
    SendResult,
    MessageEvent,
    MessageType,
)
from gateway.config import Platform


# ── Helpers ──────────────────────────────────────────────────────────────

def _strip_markdown(text: str) -> str:
    """Convert basic markdown to plain text for XMPP."""
    text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    text = re.sub(r"__(.+?)__", r"\1", text)
    text = re.sub(r"\*(.+?)\*", r"\1", text)
    text = re.sub(r"(?<!\w)_(.+?)_(?!\w)", r"\1", text)
    text = re.sub(r"`(.+?)`", r"\1", text)
    text = re.sub(r"```\w*\n?", "", text)
    text = re.sub(r"!\[([^\]]*)\]\(([^)]+)\)", r"\2", text)
    text = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1 (\2)", text)
    return text


def _split_message(content: str, max_length: int = 4000) -> List[str]:
    """Split a long message into chunks at paragraph / word boundaries."""
    lines: List[str] = []
    for paragraph in content.split("\n"):
        if not paragraph.strip():
            continue
        while len(paragraph) > max_length:
            split_at = paragraph.rfind(" ", 0, max_length)
            if split_at == -1 or split_at < max_length // 2:
                split_at = max_length
            lines.append(paragraph[:split_at].rstrip())
            paragraph = paragraph[split_at:].lstrip()
        if paragraph.strip():
            lines.append(paragraph)
    return lines if lines else [""]


# ── XMPP Adapter ──────────────────────────────────────────────────────────

class XMPPAdapter(BasePlatformAdapter):
    """Async XMPP adapter implementing the BasePlatformAdapter interface.

    Instantiated by the adapter_factory passed to register_platform().
    """

    def __init__(self, config, **kwargs):
        platform = Platform("xmpp")
        super().__init__(config=config, platform=platform)

        extra = getattr(config, "extra", {}) or {}

        # Connection settings (env vars override config.yaml)
        self.jid = os.getenv("XMPP_JID") or extra.get("jid", "")
        self.password = _get_scoped_secret("XMPP_PASSWORD") or extra.get("password", "")

        # Server auto-discovery from JID if not specified
        self.server = os.getenv("XMPP_SERVER") or extra.get("server", "")
        if not self.server and "@" in self.jid:
            self.server = self.jid.split("@", 1)[1]

        try:
            self.port = int(os.getenv("XMPP_PORT") or extra.get("port", 5222))
        except (ValueError, TypeError):
            self.port = 5222

        self.use_tls = (
            os.getenv("XMPP_USE_TLS", "").lower() in {"1", "true", "yes"}
            if os.getenv("XMPP_USE_TLS")
            else extra.get("use_tls", True)
        )

        # Auth
        allowed_jids_str = os.getenv("XMPP_ALLOWED_JIDS") or ",".join(
            str(j) for j in extra.get("allowed_jids", [])
        )
        self.allowed_jids: Set[str] = {
            j.strip().lower() for j in allowed_jids_str.split(",") if j.strip()
        }
        self.allow_all_users = (
            os.getenv("XMPP_ALLOW_ALL_USERS", "").lower() in {"1", "true", "yes"}
            if os.getenv("XMPP_ALLOW_ALL_USERS")
            else extra.get("allow_all_users", False)
        )

        # MUC settings
        self.muc_nick = os.getenv("XMPP_MUC_NICK") or extra.get("muc_nick", "")
        if not self.muc_nick and "@" in self.jid:
            self.muc_nick = self.jid.split("@", 1)[0]

        self.home_channel = os.getenv("XMPP_HOME_CHANNEL") or extra.get("home_channel", "")

        # Runtime state
        self._client = None
        self._connected = False
        self._joined_mucs: Set[str] = set()
        self._session_ready = asyncio.Event()

    @property
    def name(self) -> str:
        return "XMPP"

    # ── Connection lifecycle ──────────────────────────────────────────────

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        """Connect to the XMPP server, authenticate, and join MUCs."""
        if not self.jid or not self.password:
            logger.error("XMPP: JID and password must be configured")
            self._set_fatal_error(
                "config_missing",
                "XMPP_JID and XMPP_PASSWORD must be set",
                retryable=False,
            )
            return False

        if not self.server:
            logger.error("XMPP: server could not be determined from JID")
            self._set_fatal_error(
                "config_missing",
                "XMPP_SERVER must be set or derivable from JID",
                retryable=False,
            )
            return False

        try:
            import slixmpp
        except ImportError:
            logger.error("XMPP: slixmpp not installed. Run: pip install slixmpp")
            self._set_fatal_error(
                "missing_dependency",
                "slixmpp not installed",
                retryable=False,
            )
            return False

        # Create slixmpp client
        self._client = slixmpp.ClientXMPP(self.jid, self.password)
        self._client.register_plugin("xep_0030")   # Service Discovery
        self._client.register_plugin("xep_0045")   # MUC
        self._client.register_plugin("xep_0199")   # XMPP Ping
        self._client.register_plugin("xep_0085")   # Chat State Notifications (typing)

        # Event handlers
        self._client.add_event_handler("session_start", self._on_session_start)
        self._client.add_event_handler("message", self._on_message)
        self._client.add_event_handler("groupchat_message", self._on_groupchat_message)
        self._client.add_event_handler("disconnected", self._on_disconnected)
        self._client.add_event_handler("failed_auth", self._on_failed_auth)

        # Connect — slixmpp auto-discovers server from JID via SRV lookup.
        # If server/port are explicitly set, pass them; otherwise let slixmpp figure it out.
        logger.info("XMPP: connecting as %s (server=%s, port=%s)", self.jid, self.server, self.port)

        try:
            # connect() returns a Future; we await it to know the connection succeeded
            connect_future = self._client.connect(
                host=self.server if self.server else None,
                port=self.port if self.server else None,
            )
            await asyncio.wait_for(connect_future, timeout=30.0)

            # Wait for session to be ready (session_start event fires)
            await asyncio.wait_for(self._session_ready.wait(), timeout=30.0)

            self._connected = True
            self._mark_connected()
            logger.info("XMPP: connected and authenticated as %s", self.jid)

            # Auto-join MUC if home_channel is configured
            if self.home_channel:
                await self._join_muc(self.home_channel)

            return True

        except asyncio.TimeoutError:
            logger.error("XMPP: connection timed out")
            self._set_fatal_error("connection_timeout", "XMPP connection timed out", retryable=True)
            return False
        except Exception as e:
            logger.error("XMPP: connection error: %s", e)
            self._set_fatal_error("connect_failed", str(e), retryable=True)
            return False

    async def disconnect(self) -> None:
        """Disconnect from the XMPP server."""
        self._connected = False
        self._mark_disconnected()
        self._session_ready.clear()

        if self._client:
            try:
                for muc in list(self._joined_mucs):
                    try:
                        self._client.plugin["xep_0045"].leave_muc(
                            muc, self.muc_nick, "Hermes Agent shutting down"
                        )
                    except Exception:
                        pass
                self._client.disconnect(wait=True)
            except Exception as e:
                logger.warning("XMPP: error during disconnect: %s", e)
            finally:
                self._client = None

        self._joined_mucs.clear()

    # ── Event handlers ────────────────────────────────────────────────────

    async def _on_session_start(self, event):
        """Handle session start — send presence and get roster."""
        logger.debug("XMPP: session started")
        self._client.send_presence()
        try:
            self._client.get_roster()
        except Exception:
            pass
        self._session_ready.set()

    async def _on_message(self, msg):
        """Handle incoming 1:1 messages."""
        if msg["type"] in ("chat", "normal"):
            await self._handle_incoming_message(msg, is_muc=False)

    async def _on_groupchat_message(self, msg):
        """Handle incoming MUC messages."""
        await self._handle_incoming_message(msg, is_muc=True)

    async def _handle_incoming_message(self, msg, is_muc: bool):
        """Process incoming message and dispatch to gateway."""
        # Get sender info
        from_str = str(msg["from"])
        if is_muc:
            from_jid = from_str.split("/")[0]  # bare JID of room
            sender_nick = from_str.split("/")[1] if "/" in from_str else ""
            sender_jid = from_jid  # we don't track real JIDs in MUC
        else:
            from_jid = str(msg["from"].bare)
            sender_jid = from_jid
            sender_nick = from_jid.split("@")[0] if "@" in from_jid else from_jid

        # Ignore our own messages
        if sender_jid.lower() == self.jid.lower():
            return

        body = msg["body"]
        if not body:
            return

        # Auth check
        if not self.allow_all_users and self.allowed_jids:
            if sender_jid.lower() not in self.allowed_jids:
                logger.debug("XMPP: ignoring message from unauthorized user %s", sender_jid)
                return

        # Determine chat_id and type
        if is_muc:
            chat_id = from_jid
            chat_type = "group"
            # In MUC, only respond if addressed by nick
            addressed = False
            for prefix in (
                f"{self.muc_nick}:",
                f"{self.muc_nick},",
                f"{self.muc_nick} ",
            ):
                if body.lower().startswith(prefix.lower()):
                    body = body[len(prefix):].strip()
                    addressed = True
                    break
            if not addressed:
                return  # Ignore unaddressed MUC messages
        else:
            chat_id = sender_jid
            chat_type = "dm"

        await self._dispatch_message(
            text=body,
            chat_id=chat_id,
            chat_type=chat_type,
            user_id=sender_jid,
            user_name=sender_nick or sender_jid,
        )

    async def _on_disconnected(self, event):
        """Handle disconnection."""
        logger.warning("XMPP: disconnected")
        self._connected = False
        self._mark_disconnected()
        self._session_ready.clear()
        self._set_fatal_error("connection_lost", "XMPP connection closed", retryable=True)

    async def _on_failed_auth(self, event):
        """Handle authentication failure."""
        logger.error("XMPP: authentication failed")
        self._set_fatal_error("auth_failed", "XMPP authentication failed", retryable=False)

    # ── MUC management ────────────────────────────────────────────────────

    async def _join_muc(self, muc_jid: str) -> bool:
        """Join a MUC room."""
        if not self._client:
            return False
        try:
            muc_jid_lower = muc_jid.lower()
            await asyncio.to_thread(
                self._client.plugin["xep_0045"].join_muc,
                muc_jid,
                self.muc_nick,
                wait=True,
            )
            self._joined_mucs.add(muc_jid_lower)
            logger.info("XMPP: joined MUC %s as %s", muc_jid, self.muc_nick)
            return True
        except Exception as e:
            logger.error("XMPP: failed to join MUC %s: %s", muc_jid, e)
            return False

    async def _ensure_muc_joined(self, chat_id: str) -> bool:
        """Ensure we're joined to a MUC before sending."""
        if chat_id.lower() in self._joined_mucs:
            return True
        if "@conference." in chat_id.lower() or chat_id.lower().startswith("conference@"):
            return await self._join_muc(chat_id)
        return True  # Assume 1:1 chat

    # ── Sending ───────────────────────────────────────────────────────────

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a message to a chat or MUC."""
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        # Ensure MUC is joined if needed
        await self._ensure_muc_joined(chat_id)

        # Strip markdown
        content = _strip_markdown(content)

        # Split long messages
        chunks = _split_message(content)

        is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
        mtype = "groupchat" if is_muc else "chat"

        for chunk in chunks:
            try:
                self._client.send_message(mto=chat_id, mbody=chunk, mtype=mtype)
                if len(chunks) > 1:
                    await asyncio.sleep(0.2)
            except Exception as e:
                return SendResult(success=False, error=str(e))

        return SendResult(
            success=True,
            message_id=str(int(time.time() * 1000)),
        )

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        """Send typing indicator (Chat State Notifications — XEP-0085)."""
        if not self._client or not self._connected:
            return
        try:
            is_muc = chat_id.lower() in self._joined_mucs
            msg = self._client.make_message(
                chat_id, mtype="groupchat" if is_muc else "chat"
            )
            msg["chat_state"] = "composing"
            msg.send()
        except Exception:
            pass  # Typing indicators are optional

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
        return {
            "name": chat_id,
            "type": "group" if is_muc else "dm",
        }

    # ── Dispatch ──────────────────────────────────────────────────────────

    async def _dispatch_message(
        self,
        text: str,
        chat_id: str,
        chat_type: str,
        user_id: str,
        user_name: str,
    ) -> None:
        """Build a MessageEvent and hand it to the base class handler."""
        if not self._message_handler:
            return

        source = self.build_source(
            chat_id=chat_id,
            chat_name=chat_id,
            chat_type=chat_type,
            user_id=user_id,
            user_name=user_name,
        )

        import datetime

        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=source,
            message_id=str(int(time.time() * 1000)),
            timestamp=datetime.datetime.now(),
        )

        await self.handle_message(event)


# ── Plugin registration helpers ───────────────────────────────────────────

def check_xmpp_requirements() -> bool:
    """Check if slixmpp is available."""
    try:
        import slixmpp
        return True
    except ImportError:
        return False


def validate_config(config) -> bool:
    """Validate that the platform config has enough info to connect."""
    extra = getattr(config, "extra", {}) or {}
    jid = os.getenv("XMPP_JID") or extra.get("jid", "")
    password = _get_scoped_secret("XMPP_PASSWORD") or extra.get("password", "")
    return bool(jid and password)


def is_connected(config) -> bool:
    """Check if the platform is connected/enabled."""
    return validate_config(config)


def _env_enablement() -> Optional[dict]:
    """Seed PlatformConfig.extra from env vars for env-only setups."""
    jid = os.getenv("XMPP_JID", "")
    if not jid:
        return None
    extra: Dict[str, Any] = {"jid": jid}
    server = os.getenv("XMPP_SERVER", "")
    if server:
        extra["server"] = server
    elif "@" in jid:
        extra["server"] = jid.split("@", 1)[1]
    port = os.getenv("XMPP_PORT")
    if port:
        try:
            extra["port"] = int(port)
        except ValueError:
            pass
    if os.getenv("XMPP_USE_TLS"):
        extra["use_tls"] = os.getenv("XMPP_USE_TLS", "").lower() in {"1", "true", "yes"}
    muc_nick = os.getenv("XMPP_MUC_NICK", "")
    if muc_nick:
        extra["muc_nick"] = muc_nick
    elif "@" in jid:
        extra["muc_nick"] = jid.split("@", 1)[0]
    home_channel = os.getenv("XMPP_HOME_CHANNEL", "")
    if home_channel:
        extra["home_channel"] = home_channel
    password = _get_scoped_secret("XMPP_PASSWORD")
    if password:
        extra["password"] = password
    allowed = os.getenv("XMPP_ALLOWED_JIDS", "")
    if allowed:
        extra["allowed_jids"] = [j.strip() for j in allowed.split(",") if j.strip()]
    return extra


async def _standalone_send_xmpp(
    pconfig, chat_id, message, *, thread_id=None, media_files=None, force_document=False
) -> dict:
    """Standalone sender for cron jobs (out-of-process delivery)."""
    try:
        import slixmpp
    except ImportError:
        return {"error": "slixmpp not installed"}

    extra = getattr(pconfig, "extra", {}) or {}
    jid = os.getenv("XMPP_JID") or extra.get("jid", "")
    password = _get_scoped_secret("XMPP_PASSWORD") or extra.get("password", "")
    server = os.getenv("XMPP_SERVER") or extra.get("server", "")
    if not server and "@" in jid:
        server = jid.split("@", 1)[1]
    try:
        port = int(os.getenv("XMPP_PORT") or extra.get("port", 5222))
    except (ValueError, TypeError):
        port = 5222
    use_tls = (
        os.getenv("XMPP_USE_TLS", "").lower() in {"1", "true", "yes"}
        if os.getenv("XMPP_USE_TLS")
        else extra.get("use_tls", True)
    )
    muc_nick = os.getenv("XMPP_MUC_NICK") or extra.get("muc_nick", "")
    if not muc_nick and "@" in jid:
        muc_nick = jid.split("@", 1)[0]

    if not jid or not password or not server:
        return {"error": "XMPP not configured"}

    # Create a temporary client for standalone sending
    client = slixmpp.ClientXMPP(jid, password)
    client.register_plugin("xep_0045")  # MUC

    ready = asyncio.Event()

    def _on_start(event):
        client.send_presence()
        ready.set()

    client.add_event_handler("session_start", _on_start)

    # connect() returns a Future; slixmpp auto-discovers server from JID
    connect_future = client.connect(
        host=server if server else None,
        port=port if server else None,
    )
    try:
        await asyncio.wait_for(connect_future, timeout=30.0)
    except asyncio.TimeoutError:
        client.disconnect()
        return {"error": "XMPP connection timed out"}
    except Exception as e:
        client.disconnect()
        return {"error": f"XMPP connection failed: {e}"}

    try:
        await asyncio.wait_for(ready.wait(), timeout=15.0)
    except asyncio.TimeoutError:
        client.disconnect(wait=True)
        return {"error": "XMPP session start timed out"}

    try:
        is_muc = "@conference." in chat_id.lower()
        if is_muc:
            await asyncio.to_thread(
                client.plugin["xep_0045"].join_muc, chat_id, muc_nick, wait=True
            )
            client.send_message(mto=chat_id, mbody=message, mtype="groupchat")
        else:
            client.send_message(mto=chat_id, mbody=message, mtype="chat")
        await asyncio.sleep(0.5)
        return {"success": True, "message_id": str(int(time.time() * 1000))}
    except Exception as e:
        return {"error": str(e)}
    finally:
        client.disconnect(wait=True)


def register(ctx):
    """Plugin entry point — called by the Hermes plugin system at startup."""
    ctx.register_platform(
        name="xmpp",
        label="XMPP",
        adapter_factory=lambda cfg: XMPPAdapter(cfg),
        check_fn=check_xmpp_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["XMPP_JID", "XMPP_PASSWORD"],
        install_hint="pip install slixmpp",
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="XMPP_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send_xmpp,
        allowed_users_env="XMPP_ALLOWED_JIDS",
        allow_all_env="XMPP_ALLOW_ALL_USERS",
        max_message_length=4000,
        emoji="💬",
        pii_safe=True,
        allow_update_command=True,
        platform_hint=(
            "You are chatting via XMPP/Jabber. "
            "Support 1:1 chats and MUC (group chats). "
            "Markdown is converted to plain text. "
            "In MUCs, respond when addressed by nick."
        ),
    )
