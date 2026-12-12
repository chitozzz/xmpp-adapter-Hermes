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
    """Split a long message into <=max_length chunks, preserving line breaks.

    Packing whole lines (instead of emitting one message per line) matters: a cron
    wrapper such as "Cronjob Response: X\\n(job_id: ...)\\n---\\n\\nbody" used to arrive
    as N separate XMPP messages, so the header landed alone in the room and the body
    looked lost.
    """
    if not content.strip():
        return [""]
    chunks: List[str] = []
    current = ""
    for line in content.split("\n"):
        candidate = f"{current}\n{line}" if current else line
        if len(candidate) <= max_length:
            current = candidate
            continue
        if current:
            chunks.append(current)
        while len(line) > max_length:
            split_at = line.rfind(" ", 0, max_length)
            if split_at == -1 or split_at < max_length // 2:
                split_at = max_length
            chunks.append(line[:split_at].rstrip())
            line = line[split_at:].lstrip()
        current = line
    if current:
        chunks.append(current)
    return chunks or [""]


# ── Bot-to-bot echo guard ────────────────────────────────────────────────
# Two agents in a DM can lock into a ping-pong of short replies ("🌙" every few
# seconds, one API call each side). The MUC peer-nick filter never sees DMs, so
# the loop that burned 191 exchanges ran in a DM unseen. A rate limiter on
# *identical short text from the same sender* breaks the class at the source:
# the loop dies after a few exchanges instead of hundreds.
ECHO_WINDOW_SECONDS = 30.0
ECHO_MAX_REPEATS = 3
ECHO_SHORT_TEXT_MAX = 8
ECHO_MAX_TRACKED_KEYS = 512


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

        # MUC auto-join list (separate from home_channel, which is for cron delivery).
        # Comma-separated env var, or YAML list in extra.muc_rooms.
        muc_rooms_env = os.getenv("XMPP_MUC_ROOMS", "")
        muc_rooms_extra = extra.get("muc_rooms", []) or []
        if isinstance(muc_rooms_extra, str):
            muc_rooms_extra = [m.strip() for m in muc_rooms_extra.split(",") if m.strip()]
        self.muc_rooms: List[str] = (
            [m.strip() for m in muc_rooms_env.split(",") if m.strip()]
            or list(muc_rooms_extra)
        )

        # Extra nick aliases that count as "addressed" in MUC (e.g. Cyrillic forms).
        aliases_env = os.getenv("XMPP_MUC_NICK_ALIASES", "")
        aliases_extra = extra.get("muc_nick_aliases", []) or []
        if isinstance(aliases_extra, str):
            aliases_extra = [a.strip() for a in aliases_extra.split(",") if a.strip()]
        self.muc_nick_aliases: List[str] = (
            [a.strip() for a in aliases_env.split(",") if a.strip()]
            or list(aliases_extra)
        )

        # Topic keywords: reply in MUC when the message contains any of these,
        # even without a nick mention (hybrid mention+keyword routing).
        kw_env = os.getenv("XMPP_MUC_KEYWORDS", "")
        kw_extra = extra.get("muc_keywords", []) or []
        if isinstance(kw_extra, str):
            kw_extra = [k.strip() for k in kw_extra.split(",") if k.strip()]
        self.muc_keywords: List[str] = (
            [k.strip().lower() for k in kw_env.split(",") if k.strip()]
            or [k.strip().lower() for k in kw_extra]
        )

        # Peer bot nicks: a message addressed to one of these (start-of-message
        # nick) is a direct message to a teammate — we should NOT keyword-match
        # it for ourselves.
        peers_env = os.getenv("XMPP_MUC_PEER_NICKS", "")
        peers_extra = extra.get("muc_peer_nicks", []) or []
        if isinstance(peers_extra, str):
            peers_extra = [p.strip() for p in peers_extra.split(",") if p.strip()]
        self.muc_peer_nicks: List[str] = (
            [p.strip().lower() for p in peers_env.split(",") if p.strip()]
            or [p.strip().lower() for p in peers_extra]
        )

        # Explicit bot JIDs for the emoji-ping ban. Empty = infer from peer nicks
        # (DM localpart matches the MUC nick, e.g. ada@host ↔ "ada").
        bots_env = os.getenv("XMPP_BOT_JIDS", "")
        bots_extra = extra.get("bot_jids", []) or []
        if isinstance(bots_extra, str):
            bots_extra = [b.strip() for b in bots_extra.split(",") if b.strip()]
        self.bot_jids: Set[str] = {
            b.strip().lower() for b in bots_env.split(",") if b.strip()
        } or {b.strip().lower() for b in bots_extra}

        # Runtime state
        self._client = None
        self._connected = False
        self._joined_mucs: Set[str] = set()
        self._session_ready = asyncio.Event()
        # Echo guard state: "jid|text" -> timestamps of recent occurrences.
        self._echo_state: Dict[str, List[float]] = {}

    def _is_echo_flood(self, sender_key: str, body: str) -> bool:
        """True when the same short text from the same sender repeats too often.

        ``sender_key`` is the identity the counter is kept per: the bare JID in a
        DM, ``room|nick`` in a MUC (MUC stanzas carry the room JID, not the real
        sender, so ``nick`` is what separates participants — keying on the room
        alone would merge all of them into one counter).

        Applies to DMs and MUC alike — the bot-to-bot ping-pong that burned 191
        exchanges ran in a DM, where the MUC-only peer-nick filter never looks.
        Long messages are never dropped: repeated short pings are the loop shape.
        """
        text = body.strip()
        if len(text) > ECHO_SHORT_TEXT_MAX:
            return False
        key = f"{sender_key.lower()}|{text}"
        now = time.monotonic()
        bucket = self._echo_state.setdefault(key, [])
        while bucket and now - bucket[0] > ECHO_WINDOW_SECONDS:
            bucket.pop(0)
        bucket.append(now)
        if len(self._echo_state) > ECHO_MAX_TRACKED_KEYS:
            for old_key in [k for k in self._echo_state if k != key][:64]:
                self._echo_state.pop(old_key, None)
        return len(bucket) > ECHO_MAX_REPEATS

    def _is_emoji_only(self, text: str) -> bool:
        """No letters and no digits at all — an emoji/punctuation-only ping.

        Deliberately uncapped: a nine-emoji string is still an emoji ping, and a
        length ceiling would let longer pings slip past both this ban and the
        short-text flood guard (which stops at ECHO_SHORT_TEXT_MAX).
        """
        t = text.strip()
        return bool(t) and not re.search(r"[0-9A-Za-zА-Яа-яЁё]", t)

    def _is_peer_bot(self, sender_jid: str) -> bool:
        """Another agent on this host: peer nicks plus any explicit bot_jids.

        The two sources are additive on purpose — a config that names only a
        special case (Say, an external bridge bot) must not silently disable
        detection for the in-house agents, which come from muc_peer_nicks.
        """
        low = sender_jid.lower()
        local = low.split("@", 1)[0]
        return (
            local in self.muc_peer_nicks
            or low in self.bot_jids
            or local in self.bot_jids
        )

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
        self._client.register_plugin("xep_0363")   # HTTP File Upload (media)
        self._client.register_plugin("xep_0066")   # Out-of-Band Data (URL in message)
        self._client.register_plugin("xep_0153")   # vCard-Based Avatar Format
        self._client.register_plugin("xep_0084")   # PEP Avatar
        self._client.register_plugin("xep_0054")   # vCard Temp

        # Event handlers
        self._client.add_event_handler("session_start", self._on_session_start)
        self._client.add_event_handler("message", self._on_message)
        self._client.add_event_handler("groupchat_message", self._on_groupchat_message)
        self._client.add_event_handler("disconnected", self._on_disconnected)
        self._client.add_event_handler("failed_auth", self._on_failed_auth)
        self._client.add_event_handler("subscribe", self._on_subscribe)
        self._client.add_event_handler("subscribed", self._on_subscribed)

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

            # Auto-join any additional MUC rooms configured via muc_rooms.
            # (Separate from home_channel so cron delivery is unaffected.)
            for muc_jid in self.muc_rooms:
                if muc_jid and muc_jid.lower() != (self.home_channel or "").lower():
                    await self._join_muc(muc_jid)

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
        client = self._client
        if client is None:
            logger.debug("XMPP: _on_session_start fired after disconnect, ignoring")
            return
        try:
            client.send_presence()
            # Auto-subscribe to allowed non-MUC JIDs so our presence (online/offline)
            # shows up in their roster without them manually adding us.
            for jid in self.allowed_jids:
                if "@" in jid and not jid.split("@", 1)[1].startswith("groups."):
                    try:
                        client.send_presence(pto=jid, ptype="subscribe")
                    except Exception:
                        pass
            try:
                client.get_roster()
            except Exception:
                pass
        except Exception as e:
            logger.warning("XMPP: error during session_start: %s", e)
        self._session_ready.set()

    def _on_subscribe(self, presence):
        """Auto-accept incoming subscription requests and subscribe back,
        so the bot's presence (online/offline) shows in the user's roster."""
        try:
            self._client.send_presence(pto=presence['from'], ptype='subscribed')
            self._client.send_presence(pto=presence['from'], ptype='subscribe')
        except Exception as e:
            logger.warning("XMPP: error handling subscribe: %s", e)

    def _on_subscribed(self, presence):
        """Handle a peer accepting our subscription request (no-op)."""
        logger.debug("XMPP: %s accepted subscription", presence['from'])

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

        # Ignore our own messages (DM: by JID; MUC: by nick — MUC sender_jid is
        # the room bare JID, not the real sender, so also match our own nick).
        if sender_jid.lower() == self.jid.lower():
            return
        if is_muc and sender_nick and sender_nick.lower() == self.muc_nick.lower():
            return

        body = msg["body"]
        if not body:
            return

        # Auth check
        if not self.allow_all_users and self.allowed_jids:
            if sender_jid.lower() not in self.allowed_jids:
                logger.debug("XMPP: ignoring message from unauthorized user %s", sender_jid)
                return

        # Bot echo-ban: a bare emoji between agents never needs a model call —
        # this is the rule that makes the ping-pong structurally impossible, the
        # flood guard below is only the backstop for non-emoji short repeats.
        # In a MUC the stanza carries the room JID, so peer detection must use
        # the sender's nick there (peer nicks are nicks, not JIDs).
        peer_identity = sender_nick if is_muc else sender_jid
        if self._is_emoji_only(body) and self._is_peer_bot(peer_identity):
            logger.info(
                "XMPP: emoji ping from peer bot %s ignored (no model call)",
                peer_identity,
            )
            return

        # Echo guard: kill a bot-to-bot ping-pong before it reaches the model —
        # every dropped ping saves one API call. DM and MUC both go through here;
        # the MUC-only peer-nick filter below never sees DMs. Identity is the bare
        # JID in a DM and room|nick in a MUC (room JID alone would merge senders).
        guard_identity = f"{sender_jid}|{sender_nick}" if is_muc else sender_jid
        if self._is_echo_flood(guard_identity, body):
            logger.warning(
                "XMPP: echo loop guarded — dropped repeated %r from %s "
                "(same short text >%d× in %.0fs)",
                body.strip()[:20], guard_identity, ECHO_MAX_REPEATS, ECHO_WINDOW_SECONDS,
            )
            return

        # Determine chat_id and type
        if is_muc:
            chat_id = from_jid
            chat_type = "group"
            # In MUC, respond if addressed by nick (prefix, punctuation-tolerant,
            # or mentioned anywhere inside a short message, e.g. "привет мила").
            def _muc_addressed(body_text: str) -> bool:
                low = body_text.lower()
                nicks = [self.muc_nick] + list(self.muc_nick_aliases)
                nicks = [n for n in nicks if n]
                for n in nicks:
                    # Start-of-message with any single trailing punctuation/space
                    if re.match(rf"^{re.escape(n.lower())}\s*[:,.!\-]?\s+", low):
                        return True
                    # Mention inside a short message ("привет мила") — word boundary,
                    # whole message kept intact (no prefix strip for mid-text mention)
                    if len(low) <= 120 and re.search(
                        rf"(?<![a-zа-яё0-9]){re.escape(n.lower())}(?![a-zа-яё0-9])", low
                    ):
                        return True
                return False

            def _muc_keyword_match(body_text: str) -> bool:
                # Ключ → стем (срезаем финальную гласную) + дерево окончаний:
                # «ошибка» ловит «ошибки/ошибку/ошибок», но не «ошибочный».
                low = body_text.lower()
                endings = (
                    "", "а", "я", "ь", "ы", "и", "у", "ю", "е", "ой", "ей",
                    "ом", "ем", "ая", "ое", "ые", "ых", "ым", "ую", "ов",
                    "ев", "ам", "ям", "ах", "ях", "ами", "ями", "ью", "ья", "ье",
                )
                alt = "|".join(endings)
                for kw in self.muc_keywords:
                    kw = (kw or "").strip().lower()
                    if not kw:
                        continue
                    stems = [kw[:-1] if kw[-1] in "аяь" else kw]
                    # беглая гласная: «ошибка»→«ошибок», «картинка»→«картинок», «песня»→«песен»
                    if len(kw) > 3 and kw.endswith("ка"):
                        stems.extend([kw[:-2] + "ок", kw[:-2] + "ек"])
                    if len(kw) > 3 and kw.endswith("ня"):
                        stems.append(kw[:-2] + "ен")
                    for st in stems:
                        pat = (
                            r"(?<![a-zа-яё0-9])" + re.escape(st)
                            + r"(?:" + alt + r")?(?![a-zа-яё0-9])"
                        )
                        if re.search(pat, low):
                            return True
                return False

            def _muc_broadcast(body_text: str, nick: str) -> bool:
                # Обращение ко всем / halt — только от пользователя (не от бота).
                if nick and nick.lower() in self.muc_peer_nicks:
                    return False
                low = body_text.lower().strip()
                # Стартовые обращения и halt-команды
                for t in ("все", "всем", "всех", "стоп", "отдохнём", "отдыхаем",
                          "пауза", "остановитесь", "всем привет", "все привет"):
                    if low == t or low.startswith(t + " ") or low.startswith(t + ",") or low.startswith(t + "!"):
                        return True
                # Слова-обращения к команде — только в начале сообщения,
                # иначе «я собрал команду по проекту» поднимает всех пятерых.
                for w in ("девчонки", "девочки", "команда"):
                    if re.match(rf"^{w}(?![a-zа-яё0-9])", low):
                        return True
                return False

            # If addressed to a peer bot (start-of-message nick), it's a direct
            # message to a teammate — don't keyword-match for ourselves.
            _low = body.lower()
            for pn in self.muc_peer_nicks:
                if pn and re.match(rf"^{re.escape(pn)}\s*[:,.!\-]?\s+", _low):
                    return

            if not _muc_addressed(body) and not _muc_keyword_match(body) and not _muc_broadcast(body, sender_nick):
                return  # Ignore unaddressed MUC messages (unless topic keyword matches)
            # If the message *starts* with the nick, strip it before dispatch
            low = body.lower()
            nicks = [self.muc_nick] + list(self.muc_nick_aliases)
            nicks = [n for n in nicks if n]
            for n in nicks:
                m = re.match(
                    rf"^{re.escape(n.lower())}\s*[:,.!\-]?\s+", body, re.IGNORECASE
                )
                if m:
                    body = body[m.end():].strip()
                    break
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
            # slixmpp 1.17 join_muc returns an asyncio.Future bound to the running
            # loop. Never wrap it in asyncio.to_thread() (creates the Future
            # off-loop and leaves message delivery half-wired) and never pass
            # wait= (kills the join). Await the Future with a timeout so a
            # stalled join can't hang the whole connect().
            joined = self._client.plugin["xep_0045"].join_muc(
                muc_jid,
                self.muc_nick,
            )
            if asyncio.isfuture(joined) or asyncio.iscoroutine(joined):
                await asyncio.wait_for(joined, timeout=20.0)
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

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        """Send a local image file via XEP-0363 (HTTP File Upload).

        Uploads the file to the XMPP server's HTTP upload service, then sends
        the resulting URL as an Out-of-Band Data (XEP-0066) link in the message.
        Falls back to sending a text notice if upload is unavailable.
        """
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        import os
        import mimetypes

        if not os.path.isfile(image_path):
            logger.error("XMPP: image file not found: %s", image_path)
            return SendResult(success=False, error="Image file not found")

        filename = os.path.basename(image_path)
        size = os.path.getsize(image_path)
        mime_type = mimetypes.guess_type(image_path)[0] or "application/octet-stream"

        try:
            # Try XEP-0363 HTTP File Upload
            url = await self._upload_file(image_path, filename, size, mime_type)
            if url:
                # Send the URL via XEP-0066 (Out-of-Band Data)
                await self._ensure_muc_joined(chat_id)
                is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
                mtype = "groupchat" if is_muc else "chat"

                msg = self._client.make_message(mto=chat_id, mtype=mtype)
                if caption:
                    msg["body"] = caption
                msg["oob"]["url"] = url
                msg.send()
                await asyncio.sleep(0.3)
                logger.info("XMPP: sent image %s via HTTP Upload: %s", filename, url)
                return SendResult(success=True, message_id=str(int(time.time() * 1000)))
            else:
                logger.warning("XMPP: HTTP File Upload unavailable, falling back to text notice")
                text = f"📎 {caption}\n⚠️ Couldn't deliver image natively (no HTTP Upload service)." if caption else "⚠️ Couldn't deliver image natively (no HTTP Upload service)."
                return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

        except Exception as e:
            logger.error("XMPP: error sending image file: %s", e, exc_info=True)
            text = f"📎 {caption}\n⚠️ Image delivery failed: {e}" if caption else f"⚠️ Image delivery failed: {e}"
            return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

    async def _upload_file(self, filepath: str, filename: str, size: int, mime_type: str) -> Optional[str]:
        """Upload a file via XEP-0363 HTTP File Upload and return the URL."""
        if not self._client:
            return None
        try:
            # Access plugin via dict-style, not .get() — slixmpp PluginManager
            # requires a default arg for .get() in some versions
            try:
                upload = self._client.plugin.get('xep_0363', None)
            except (KeyError, Exception):
                logger.error("XMPP: xep_0363 plugin not loaded")
                return None
            if not upload:
                return None
            # upload_file is async — call directly in the event loop
            url = await upload.upload_file(
                filename,
                size,
                mime_type,
                input_file=open(filepath, "rb"),
                timeout=60,
            )
            return str(url)
        except Exception as e:
            logger.error("XMPP: HTTP File Upload failed: %s", e, exc_info=True)
            return None

    async def set_avatar(self, image_path: str) -> dict:
        """Set the bot's XMPP avatar from a local image file.

        Uses XEP-0153 (vCard-Based Avatar) via XEP-0054 (vCard Temp).
        Also publishes via XEP-0084 (PEP Avatar) for modern clients.

        Args:
            image_path: Path to the image file (PNG, JPEG, etc.)

        Returns:
            dict with success status and details.
        """
        if not self._client or not self._connected:
            return {"success": False, "error": "Not connected"}

        import os
        import mimetypes
        import base64

        if not os.path.isfile(image_path):
            return {"success": False, "error": f"Image file not found: {image_path}"}

        filename = os.path.basename(image_path)
        mime_type = mimetypes.guess_type(image_path)[0] or "image/png"

        # Read and encode image
        with open(image_path, "rb") as f:
            avatar_bytes = f.read()

        size = len(avatar_bytes)
        if size > 65536:
            # vCard avatars should be small; resize if needed
            logger.warning("XMPP: avatar is %d bytes (>64KB), some servers may reject it", size)

        logger.info("XMPP: setting avatar from %s (%s, %d bytes)", filename, mime_type, size)

        results = {}

        # Method 1: XEP-0153 vCard avatar (most compatible)
        try:
            await asyncio.wait_for(
                self._client.plugin["xep_0153"].set_avatar(
                    avatar=avatar_bytes,
                    mtype=mime_type,
                ),
                timeout=30.0,
            )
            results["vcard_avatar"] = "ok"
            logger.info("XMPP: vCard avatar set successfully")
        except Exception as e:
            results["vcard_avatar"] = f"error: {e}"
            logger.error("XMPP: failed to set vCard avatar: %s", e)

        # Method 2: XEP-0084 PEP avatar (modern clients)
        try:
            await asyncio.wait_for(
                self._client.plugin["xep_0084"].publish_avatar(avatar_bytes),
                timeout=30.0,
            )
            results["pep_avatar"] = "ok"
            logger.info("XMPP: PEP avatar published successfully")
        except Exception as e:
            results["pep_avatar"] = f"error: {e}"
            logger.error("XMPP: failed to publish PEP avatar: %s", e)

        # Update presence to trigger avatar refresh
        try:
            self._client.send_presence()
        except Exception:
            pass

        success = any(v == "ok" for v in results.values())
        return {"success": success, "results": results}

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send an image by URL via XEP-0066 (Out-of-Band Data)."""
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        await self._ensure_muc_joined(chat_id)
        is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
        mtype = "groupchat" if is_muc else "chat"

        try:
            msg = self._client.make_message(mto=chat_id, mtype=mtype)
            if caption:
                msg["body"] = caption
            msg["oob"]["url"] = image_url
            msg.send()
            await asyncio.sleep(0.3)
            return SendResult(success=True, message_id=str(int(time.time() * 1000)))
        except Exception as e:
            logger.error("XMPP: error sending image URL: %s", e)
            # Fallback to text
            text = f"{caption}\n{image_url}" if caption else image_url
            return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

    async def send_voice(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        """Send a voice message via XEP-0363 HTTP File Upload + OOB.

        This is called by the gateway when delivering TTS audio.
        Delegates to send_audio_file which uploads the file and sends
        the URL as an Out-of-Band Data link.
        """
        return await self.send_audio_file(
            chat_id=chat_id,
            audio_path=audio_path,
            caption=caption,
            reply_to=reply_to,
            metadata=metadata,
            **kwargs,
        )

    async def send_video(
        self,
        chat_id: str,
        video_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        """Send a local video file via XEP-0363 (HTTP File Upload).

        Uploads the file to the XMPP server's HTTP upload service, then sends
        the resulting URL as an Out-of-Band Data (XEP-0066) link in the message.
        Falls back to sending a text notice if upload is unavailable.
        """
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        import os
        import mimetypes

        if not os.path.isfile(video_path):
            logger.error("XMPP: video file not found: %s", video_path)
            return SendResult(success=False, error="Video file not found")

        filename = os.path.basename(video_path)
        size = os.path.getsize(video_path)
        mime_type = mimetypes.guess_type(video_path)[0] or "video/mp4"

        # Ensure proper video MIME type
        if not mime_type.startswith("video/"):
            mime_type = "video/mp4"

        try:
            # Try XEP-0363 HTTP File Upload
            url = await self._upload_file(video_path, filename, size, mime_type)
            if url:
                # Send the URL via XEP-0066 (Out-of-Band Data)
                await self._ensure_muc_joined(chat_id)
                is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
                mtype = "groupchat" if is_muc else "chat"

                msg = self._client.make_message(mto=chat_id, mtype=mtype)
                if caption:
                    msg["body"] = caption
                msg["oob"]["url"] = url
                msg.send()
                await asyncio.sleep(0.3)
                logger.info("XMPP: sent video %s via HTTP Upload: %s", filename, url)
                return SendResult(success=True, message_id=str(int(time.time() * 1000)))
            else:
                logger.warning("XMPP: HTTP File Upload unavailable, falling back to text notice")
                text = f"🎬 {caption}\n⚠️ Couldn't deliver video natively (no HTTP Upload service)." if caption else "⚠️ Couldn't deliver video natively (no HTTP Upload service)."
                return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

        except Exception as e:
            logger.error("XMPP: error sending video file: %s", e, exc_info=True)
            text = f"🎬 {caption}\n⚠️ Video delivery failed: {e}" if caption else f"⚠️ Video delivery failed: {e}"
            return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        """Send a local document/file via XEP-0363 (HTTP File Upload).

        Uploads any file type to the XMPP server's HTTP upload service, then
        sends the resulting URL as an Out-of-Band Data (XEP-0066) link.
        Falls back to a text notice if upload is unavailable.
        """
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        import os
        import mimetypes

        if not os.path.isfile(file_path):
            logger.error("XMPP: document file not found: %s", file_path)
            return SendResult(success=False, error="File not found")

        filename = file_name or os.path.basename(file_path)
        size = os.path.getsize(file_path)
        mime_type = mimetypes.guess_type(file_path)[0] or "application/octet-stream"

        try:
            url = await self._upload_file(file_path, filename, size, mime_type)
            if url:
                await self._ensure_muc_joined(chat_id)
                is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
                mtype = "groupchat" if is_muc else "chat"

                msg = self._client.make_message(mto=chat_id, mtype=mtype)
                if caption:
                    msg["body"] = caption
                else:
                    msg["body"] = filename
                msg["oob"]["url"] = url
                msg.send()
                await asyncio.sleep(0.3)
                logger.info("XMPP: sent document %s via HTTP Upload: %s", filename, url)
                return SendResult(success=True, message_id=str(int(time.time() * 1000)))
            else:
                logger.warning("XMPP: HTTP File Upload unavailable, falling back to text notice")
                text = f"📎 {caption}\n⚠️ Couldn't deliver file natively (no HTTP Upload service)." if caption else "⚠️ Couldn't deliver file natively (no HTTP Upload service)."
                return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

        except Exception as e:
            logger.error("XMPP: error sending document file: %s", e, exc_info=True)
            text = f"📎 {caption}\n⚠️ File delivery failed: {e}" if caption else f"⚠️ File delivery failed: {e}"
            return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

    async def send_audio_file(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        """Send a local audio file via XEP-0363 (HTTP File Upload).

        Uploads the file to the XMPP server's HTTP upload service, then sends
        the resulting URL as an Out-of-Band Data (XEP-0066) link in the message.
        Falls back to sending a text notice if upload is unavailable.

        Supports common audio MIME types: audio/mpeg (mp3), audio/ogg (ogg/opus),
        audio/wav, audio/x-wav, audio/mp4 (m4a).
        """
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        import os
        import mimetypes

        if not os.path.isfile(audio_path):
            logger.error("XMPP: audio file not found: %s", audio_path)
            return SendResult(success=False, error="Audio file not found")

        filename = os.path.basename(audio_path)
        size = os.path.getsize(audio_path)
        mime_type = mimetypes.guess_type(audio_path)[0] or "audio/mpeg"

        # Ensure proper audio MIME type
        if not mime_type.startswith("audio/"):
            mime_type = "audio/mpeg"

        try:
            # Try XEP-0363 HTTP File Upload
            url = await self._upload_file(audio_path, filename, size, mime_type)
            if url:
                # Send the URL via XEP-0066 (Out-of-Band Data)
                await self._ensure_muc_joined(chat_id)
                is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
                mtype = "groupchat" if is_muc else "chat"

                msg = self._client.make_message(mto=chat_id, mtype=mtype)
                if caption:
                    msg["body"] = caption
                msg["oob"]["url"] = url
                msg.send()
                await asyncio.sleep(0.3)
                logger.info("XMPP: sent audio %s via HTTP Upload: %s", filename, url)
                return SendResult(success=True, message_id=str(int(time.time() * 1000)))
            else:
                logger.warning("XMPP: HTTP File Upload unavailable, falling back to text notice")
                text = f"🎙️ {caption}\n⚠️ Couldn't deliver audio natively (no HTTP Upload service)." if caption else "⚠️ Couldn't deliver audio natively (no HTTP Upload service)."
                return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

        except Exception as e:
            logger.error("XMPP: error sending audio file: %s", e, exc_info=True)
            text = f"🎙️ {caption}\n⚠️ Audio delivery failed: {e}" if caption else f"⚠️ Audio delivery failed: {e}"
            return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

    async def send_audio_url(
        self,
        chat_id: str,
        audio_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send audio by URL via XEP-0066 (Out-of-Band Data)."""
        if not self._client or not self._connected:
            return SendResult(success=False, error="Not connected")

        await self._ensure_muc_joined(chat_id)
        is_muc = chat_id.lower() in self._joined_mucs or "@conference." in chat_id.lower()
        mtype = "groupchat" if is_muc else "chat"

        try:
            msg = self._client.make_message(mto=chat_id, mtype=mtype)
            if caption:
                msg["body"] = caption
            msg["oob"]["url"] = audio_url
            msg.send()
            await asyncio.sleep(0.3)
            return SendResult(success=True, message_id=str(int(time.time() * 1000)))
        except Exception as e:
            logger.error("XMPP: error sending audio URL: %s", e)
            # Fallback to text
            text = f"{caption}\n{audio_url}" if caption else audio_url
            return await self.send(chat_id=chat_id, content=text, reply_to=reply_to, metadata=metadata)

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
    # Отдельный ник для разовой отправки: ник гейтвея в комнате уже занят,
    # вход с тем же ником падает по конфликту и сообщение не уходит.
    muc_nick = f"{muc_nick}-cli"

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
        # Комната определяется не только «классическим» @conference.: у Snikket/Prosody
        # бывают собственные MUC-сервисы (@groups., @muc., @room.). Список префиксов
        # переопределяется через XMPP_MUC_DOMAINS (через запятую).
        muc_tokens = [
            t.strip().lower()
            for t in os.getenv("XMPP_MUC_DOMAINS", "@conference.,@groups.,@muc.,@room.").split(",")
            if t.strip()
        ]
        is_muc = any(tok in chat_id.lower() for tok in muc_tokens)
        if is_muc:
            try:
                # slixmpp 1.17: join_muc(room, nick, ...) возвращает Future и НЕ знает
                # параметра wait= — передача wait убивала вход в комнату, и сообщение
                # уходило как личное (mtype=chat) в комнатный JID, то есть терялось.
                joined = client.plugin["xep_0045"].join_muc(chat_id, muc_nick)
                if asyncio.isfuture(joined) or asyncio.iscoroutine(joined):
                    await asyncio.wait_for(joined, timeout=20.0)
            except Exception:
                # Не комната, а обычный JID — шлём как личное сообщение.
                is_muc = False
        if is_muc:
            client.send_message(mto=chat_id, mbody=message, mtype="groupchat")
        else:
            client.send_message(mto=chat_id, mbody=message, mtype="chat")
        await asyncio.sleep(0.5)
        return {"success": True, "message_id": str(int(time.time() * 1000)), "muc": is_muc}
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
