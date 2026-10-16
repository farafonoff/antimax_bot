from __future__ import annotations

import asyncio
import time
from datetime import datetime
from io import BytesIO
from typing import Any, Optional

from aiogram import Bot
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.types import InputFile
from pymax import Client
from pymax.types import Name
from pymax.types.domain import PhotoAttachment, Presence

from app.auth_flow import AuthCoordinator
from app.db import LinksDB
from app.logger import log
from app.sms_provider import SmsInbox


HISTORY_LIMIT = 20
PRESENCE_GRACE_SECONDS = 30  # initial presence snapshot window before going live
PRESENCE_POLL_INTERVAL = 60  # seconds between CONTACT_PRESENCE refreshes
PRESENCE_EDIT_INTERVAL = 90  # seconds between edits of the live presence message
STATUS_ONLINE_WINDOW = 300  # seen within this window counts as "online"
PRESENCE_MSG_KEY = "__presence_feed_msg__"  # links-table key for the live msg id
FORWARDS_FEED_KEY = "__forwards_feed__"  # links-table key for the receipts topic
QR_LOGIN_KEY = "__qr_login_msg__"  # links-table key for the current login-QR msg id


def forwards_feed_key(tg_channel_id: int) -> str:
    """links-table key for one source channel's own receipts topic.

    Receipts are split per source channel; FORWARDS_FEED_KEY remains the
    shared fallback (and is where receipts created before the split live --
    those keep their persisted feedback_chat_id/receipt_msg_id, so they are
    edited in place and never re-resolve a target).
    """
    return f"__forwards_feed_{int(tg_channel_id)}__"


class Context:
    """Shared mutable state wiring the MAX and Telegram sides together."""

    def __init__(
        self,
        settings,
        bot: Bot,
        db: LinksDB,
        sms: SmsInbox,
    ) -> None:
        self.settings = settings
        self.group_id: int = settings.telegram_group_id
        self.owner_id: int = settings.telegram_owner_id
        self.bot: Bot = bot
        self.db: LinksDB = db
        self.sms: SmsInbox = sms
        # Which way to authenticate when MAX needs a login (QR by default).
        # Lives here, not in the flow, because the client is rebuilt on every
        # reconnect and a /login sms must not be forgotten by that rebuild.
        self.auth: AuthCoordinator = AuthCoordinator()

        self.max_client: Optional[Client] = None
        self.max_ready: asyncio.Event = asyncio.Event()
        self.max_chats: dict[str, str] = {}  # str(chat_id) -> title/name
        self.dialog_user_to_chat: dict[int, int] = {}  # user_id -> 1:1 chat_id
        self.presence: dict[int, Any] = {}  # user_id -> Presence
        self.user_names: dict[int, str] = {}  # user_id -> full name (cached)
        self.presence_feed_thread_id: Optional[int] = None
        self.logs_feed_thread_id: Optional[int] = None
        self.forwards_feed_thread_id: Optional[int] = None
        # tg_channel_id -> its receipts topic (one topic per source channel).
        self.forward_feed_threads: dict[int, int] = {}
        # tg_channel_id -> title, so a receipt doesn't need a get_chat per post.
        self.tg_channel_titles: dict[int, str] = {}
        # Live presence message: ONE editable message refreshed periodically,
        # instead of posting a new message per event/snapshot.
        self._presence_live_msg_id: Optional[int] = None
        self._presence_dirty: bool = True  # something changed -> edit soon
        self._presence_last_edit: float = 0.0
        self._last_presence_update: float = 0.0  # timestamp of last successful fetch_presence_map
        # When `max_ready` was first observed clear (0 = currently up, or never
        # went down). The watchdog's hard-restart escalation times against this:
        # force-stopping the client is not always enough to get MAX talking
        # again, and a supervisor-level restart has to know how long it has been
        # down, not just that it is down.
        self._max_down_since: float = 0.0
        self.self_user_id: Optional[int] = None
        self.max_owner_name: str = "MAX"
        self.bot_id: Optional[int] = None

        # MAX presence status code that means "online now" (best-effort; tweak if needed).
        self.STATUS_ONLINE = 1
        # seen within this many seconds is treated as online too.
        self.STATUS_ONLINE_WINDOW = STATUS_ONLINE_WINDOW
        self._presence_poll_task: Optional[asyncio.Task] = None
        # Retry hook for a stuck forward queue, offered after each successful
        # presence fetch (see schedule_pending_retry). Set by main.py.
        self.on_max_alive: Optional[Any] = None
        self._pending_retry_task: Optional[asyncio.Task] = None
        self._last_pending_sweep: float = 0.0

        # Connectivity: surface MAX (dis)connect events to the Telegram feed.
        self.max_started: bool = False
        self.max_disconnected: bool = False

        # Known TG channels/groups where bot was added
        self.known_tg_channels: dict[int, dict] = {}

    def max_transport_connected(self) -> Optional[bool]:
        """pymax's own transport-level liveness, or None if it can't be read.

        `max_ready` only flips when pymax reports a disconnect, which it
        doesn't always do promptly -- so between the transport actually dying
        and `on_disconnect` running, `max_ready` still claims MAX is usable and
        a send is attempted against a dead socket ("Not connected to the
        server"). Both pymax transports expose a synchronous `connected`
        property reflecting the socket, which is exactly the condition that
        raises that error, so this answers "can I talk to MAX right now?"
        without spending a round trip.

        None means "no opinion" (no client, or a pymax layout we don't
        recognise) and must be treated as *don't block* -- the watchdog and the
        forward paths use it to shorten the window, never to refuse to send.
        """
        client = self.max_client
        if client is None:
            return None
        try:
            return bool(client._connection.transport.connected)
        except Exception:  # noqa: BLE001
            return None

    def schedule_pending_retry(self) -> None:
        """Offer MAX a chance to drain its pending-forward queue, now that we
        know it can serve a request.

        Called after every *successful* presence fetch, which is why this exists:
        the queue is otherwise only retried on a reconnect, so a post queued
        after a transient failure sits there indefinitely while MAX stays up
        (and holds up every post behind it). Tying the retry to a real round
        trip means it is never spent against a dead connection.

        Runs as a task so a sweep (which can take seconds per queued post) can't
        stall the presence feed, and is skipped if the previous one is still
        going. `on_max_alive` is a callback rather than an import because
        Context cannot import `app.tg_bot` (forwarding imports app.max_client,
        which imports Context).
        """
        if self.on_max_alive is None:
            return
        if self._pending_retry_task is not None and not self._pending_retry_task.done():
            return
        self._pending_retry_task = asyncio.create_task(self._run_on_max_alive())

    async def _run_on_max_alive(self) -> None:
        try:
            await self.on_max_alive(self)
        except Exception as exc:  # noqa: BLE001
            log.warning("on_max_alive hook failed: %s", exc)

    # ---- MAX-side helpers -------------------------------------------------
    def name_for(self, chat_id, fallback: str | None = None) -> str:
        key = str(chat_id)
        title = self.max_chats.get(key) or self.max_chats.get(str(int(chat_id)) if str(chat_id).lstrip("-").isdigit() else key)
        if title:
            return title
        return fallback or "MAX"

    def _chat_is_dialog(self, chat) -> bool:
        ctype = getattr(chat, "type", None)
        val = getattr(ctype, "value", ctype)
        return str(val) == "DIALOG"

    async def load_max_chats(self) -> None:
        if self.max_client is None:
            return
        client = self.max_client
        try:
            chats = await client.fetch_chats()
        except Exception as exc:  # noqa: BLE001
            log.warning("fetch_chats failed: %s", exc)
            return

        self_id = self.self_user_id

        # First pass: build titles + the user_id -> 1:1 chat_id map.
        for c in chats:
            cid = str(getattr(c, "id", ""))
            title = getattr(c, "title", None) or getattr(c, "name", None)
            parts = getattr(c, "participants", {}) or {}
            other_id = next((uid for uid in parts.keys() if uid != self_id), None)
            if not title and other_id is not None:
                title = self.user_names.get(other_id) or f"chat {cid}"
            if not title:
                title = f"chat {cid}"
            self.max_chats[cid] = title
            if self._chat_is_dialog(c) and other_id is not None:
                try:
                    cid_int = int(getattr(c, "id", cid))
                except (TypeError, ValueError):
                    continue
                self.dialog_user_to_chat[int(other_id)] = cid_int

        # Resolve display names for 1:1 counterpart users.
        candidate_uids = [
            uid for uid in self.dialog_user_to_chat if uid not in self.user_names
        ]
        if candidate_uids:
            try:
                users = await client.fetch_users(list(candidate_uids)) or []
            except Exception as exc:  # noqa: BLE001
                log.debug("fetch_users failed: %s", exc)
                users = []
            for u in users:
                if u is not None and getattr(u, "id", None) is not None:
                    name = self.user_full_name(u) or str(u.id)
                    self.user_names[u.id] = name
                    cid = self.dialog_user_to_chat.get(u.id)
                    if cid is not None and str(cid) in self.max_chats:
                        self.max_chats[str(cid)] = name

        # Seed presence immediately from CONTACT_PRESENCE. PyMax doesn't wrap
        # opcode 35 and get_chat_members 404s on personal chats, so this is the
        # only way to read presence. The poll loop keeps it fresh.
        try:
            await asyncio.shield(asyncio.wait_for(self.fetch_presence_map(), timeout=20))
        except Exception as exc:  # noqa: BLE001
            log.debug("initial CONTACT_PRESENCE seed failed: %s", exc)

        log.info(
            "Loaded %d MAX chats (%d dialogs, %d presence cached)",
            len(self.max_chats),
            len(self.dialog_user_to_chat),
            len(self.presence),
        )

    async def linked_peer_user_ids(self) -> set[int]:
        """Counterpart user_ids of currently-linked 1:1 (DIALOG) chats only.

        Presence is tracked exclusively for these peers: group/channel chats are
        excluded (their presence is not meaningful to us). This is the cache
        invalidation boundary — anything outside this set is dropped on each
        poll.
        """
        chat_id_to_user = {c: u for u, c in self.dialog_user_to_chat.items()}
        uids: set[int] = set()
        links = []
        try:
            links = await self.db.alist_links()
        except Exception:  # noqa: BLE001
            links = []
        for link in links:
            mid = self.db.coerce_chat_id(link["max_chat_id"])
            if not isinstance(mid, int):
                continue
            # 1:1 chat: max_chat_id IS the counterpart user id.
            if mid in chat_id_to_user:
                uids.add(chat_id_to_user[mid])
            elif mid in self.dialog_user_to_chat:
                uids.add(mid)
        return uids

    async def fetch_presence_map(self, extra_uids: Optional[set[int]] = None) -> Optional[dict[int, Any]]:
        """Pull the full presence map via the CONTACT_PRESENCE request (opcode 35).

        MAX has no public per-user presence RPC and PyMax doesn't wrap this
        call, so we send it raw. The server returns ``{user_id: {seen, status}}``
        for the account's contacts.

        Cache invalidation: only presence for *linked* 1:1 peers (plus any
        explicitly-requested ``extra_uids`` from /presence queries) is cached;
        everything else is pruned so stale entries don't linger.

        Returns ``None`` if MAX was never actually contacted (no client yet,
        no known peer to query through, or the request itself failed) so
        callers -- notably the watchdog's staleness check -- can tell "we
        tried and it worked" apart from "we didn't really try". Only a
        genuine response (even with an empty/malformed payload) counts as
        contact.
        """

        client = self.max_client
        if client is None or self.self_user_id is None:
            return None
        # The request needs a known contact_id; any dialog peer works and the
        # server returns presence for all contacts in the response.
        peer = next(iter(self.dialog_user_to_chat.keys()), None)
        if peer is None:
            return None
        try:
            from pymax.protocol import Opcode
            resp = await client._app.invoke(
                Opcode.CONTACT_PRESENCE,
                payload={"contact_id": int(peer)},
                timeout=15,
            )
        except Exception as exc:  # noqa: BLE001
            log.debug("CONTACT_PRESENCE failed: %s", exc)
            return None
        payload = getattr(resp, "payload", None) or {}
        raw = payload.get("presence") or {}
        if not isinstance(raw, dict):
            return self.presence
        keep = await self.linked_peer_user_ids()
        if extra_uids:
            keep |= set(extra_uids)
        changed = 0
        missing = []
        for uid_s, pdata in raw.items():
            try:
                uid = int(uid_s)
            except (TypeError, ValueError):
                continue
            if uid not in keep:
                continue
            prev = self.presence.get(uid)
            p = Presence(
                status=pdata.get("status") if isinstance(pdata, dict) else None,
                seen=pdata.get("seen") if isinstance(pdata, dict) else None,
            )
            self.presence[uid] = p
            if prev != p:
                changed += 1
                log.debug("presence update uid=%s status=%s seen=%s", uid, p.status, p.seen)
            if uid not in self.user_names:
                missing.append(uid)
        # Invalidate: drop presence/names for peers that are no longer linked.
        for uid in list(self.presence.keys()):
            if uid not in keep:
                self.presence.pop(uid, None)
                self.user_names.pop(uid, None)
        log.info(
            "CONTACT_PRESENCE: %d contacts reported, %d cached for %d linked peers (%d changed)",
            len(raw), len(keep & set(raw.keys())), len(self.presence), changed,
        )
        # Resolve missing user names in a single batched fetch_users call.
        if missing:
            try:
                users = await self.fetch_users(missing)
                self.user_names.update(users)
            except Exception as exc:  # noqa: BLE001
                log.debug("batch fetch_users failed: %s", exc)
        return self.presence

    async def _presence_poll_loop(self) -> None:
        """Refresh presence periodically; mirror into ONE editable message.
        Never exits on errors — a deleted topic or failed edit just retries."""
        await asyncio.sleep(PRESENCE_GRACE_SECONDS)
        last_fetch = 0.0
        while True:
            try:
                now = time.time()
                if now - last_fetch >= PRESENCE_POLL_INTERVAL:
                    if self.max_ready.is_set():
                        result = await self.fetch_presence_map()
                        if result is not None:
                            # Only stamp this on an actual contact -- the
                            # watchdog relies on it going stale when MAX
                            # stops responding, which it can't do if this is
                            # bumped regardless of whether anything happened.
                            self._last_presence_update = time.time()
                            # ...and on the same evidence, let a stuck
                            # forward queue be retried (throttled by the hook).
                            self.schedule_pending_retry()
                        self._presence_dirty = True
                    last_fetch = now
                if self._presence_dirty or now - self._presence_last_edit >= PRESENCE_EDIT_INTERVAL:
                    if not self.max_ready.is_set():
                        await asyncio.sleep(15)
                        continue
                    try:
                        await self._update_presence_live_message()
                        self._presence_dirty = False
                        self._presence_last_edit = time.time()
                    except TelegramBadRequest as exc:
                        if "message thread not found" in str(exc).lower():
                            log.warning("presence topic deleted; recreating")
                            await self._invalidate_presence_topic()
                            await self._update_presence_live_message()
                            self._presence_dirty = False
                            self._presence_last_edit = time.time()
                        else:
                            raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning("presence tick failed: %s", exc)
            await asyncio.sleep(15)

    async def _invalidate_presence_topic(self) -> None:
        """Forget the presence topic + live message (e.g. topic was deleted)."""
        self.presence_feed_thread_id = None
        self._presence_live_msg_id = None
        # 0 is treated as "no topic" by get_or_create_* -> forces recreation.
        await self.db.aadd_link("__presence_feed__", 0, "MAX presence")
        await self.db.aadd_link(PRESENCE_MSG_KEY, 0, "presence live message")

    def start_presence_poll(self) -> None:
        if self._presence_poll_task is None or self._presence_poll_task.done():
            self._presence_poll_task = asyncio.create_task(self._presence_poll_loop())

    async def _build_presence_snapshot_text(self) -> str:
        stamp = self._fmt_time(time.time()) or ""
        if not self.max_ready.is_set():
            head = f"🔴 <b>MAX presence · ОТКЛЮЧЁН</b> · <code>{stamp}</code>"
            if not self.presence:
                return f"{head}\n<i>нет кэша (MAX отключён)</i>"
            lines = [head, "<i>показан последний кэш:</i>"]
        else:
            head = f"<b>MAX presence</b> · <code>{stamp}</code>"
            if not self.presence:
                return f"{head}\n<i>нет данных о контактах</i>"
            lines = [head]
        for uid in sorted(self.presence.keys()):
            name = await self.resolve_user_name(uid)
            pstr = self.presence_str(uid) or "нет данных"
            lines.append(f"👤 <code>{uid}</code> — {name}: {pstr}")
        return "\n".join(lines)

    async def _update_presence_live_message(self) -> None:
        """Create once, then EDIT the single live presence message."""
        tid = await self.get_or_create_presence_feed_topic()
        if tid is None:
            return
        text = await self._build_presence_snapshot_text()
        if self._presence_live_msg_id is None:
            row = await self.db.aget_link(PRESENCE_MSG_KEY)
            if row and row.get("tg_topic_id"):
                self._presence_live_msg_id = int(row["tg_topic_id"])
        try:
            await self.bot.edit_message_text(
                text,
                chat_id=self.group_id,
                message_id=self._presence_live_msg_id,
                parse_mode=ParseMode.HTML,
            )
            return
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return
            # deleted / never existed -> fall through and (re)create below
            self._presence_live_msg_id = None
        except TypeError:
            pass  # msg id unknown yet
        msg = await self.tg_post(tid, text)
        new_id = getattr(msg, "message_id", None)
        if new_id:
            self._presence_live_msg_id = new_id
            await self.db.aadd_link(PRESENCE_MSG_KEY, new_id, "presence live message")

    @staticmethod
    def user_full_name(user) -> str:
        if user is None:
            return ""
        names = getattr(user, "names", None)
        if names:
            n: Name = names[0]
            full = f"{n.first_name or ''} {n.last_name or ''}".strip()
            if full:
                return full
        return ""

    @staticmethod
    def _humanize_age(seconds: float) -> str:
        s = max(0, int(seconds))
        if s < 60:
            return f"{s} секунд"
        m = s // 60
        if m < 60:
            return f"{m} минут"
        h = m // 60
        if h < 24:
            return f"{h} часов"
        d = h // 24
        return f"{d} дней"

    def presence_str(self, user_id) -> str:
        """Human-readable presence from the cached presence map."""
        if user_id is None:
            return ""
        try:
            p = self.presence.get(int(user_id))
        except (TypeError, ValueError):
            p = self.presence.get(user_id)
        if p is None:
            return ""
        if getattr(p, "status", None) == self.STATUS_ONLINE:
            return "🟢 в сети"
        seen = getattr(p, "seen", None)
        if seen:
            age = time.time() - float(seen)
            # MAX only pushes `seen` when the contact is visible; a very recent
            # seen timestamp means the user is effectively online right now.
            if age <= self.STATUS_ONLINE_WINDOW:
                return "🟢 в сети"
            return "был " + self._humanize_age(age) + " назад"
        return ""

    def with_presence(self, user_id) -> str:
        p = self.presence_str(user_id)
        return f" ({p})" if p else ""

    async def sender_name(self, sender_id, client: Client) -> str:
        if sender_id is None:
            return "MAX"
        try:
            user = await client.get_user(sender_id)
        except Exception as exc:  # noqa: BLE001
            log.debug("get_user failed: %s", exc)
            return str(sender_id)
        name = self.user_full_name(user)
        return name or str(sender_id)

    # ---- Telegram-side gateways -----------------------------------------
    async def tg_create_topic(self, name: str):
        topic = await self.bot.create_forum_topic(chat_id=self.group_id, name=name[:120])
        log.info("Created Telegram topic %s -> %s", topic.message_thread_id, name)
        return topic

    async def _safe(self, coro_factory):
        """Run a Telegram API call with automatic 429 retry (flood control)."""
        try:
            return await coro_factory()
        except TelegramRetryAfter as exc:
            delay = getattr(exc, "retry_after", None) or 5
            log.warning("TG flood control: sleeping %ss before retry", delay)
            await asyncio.sleep(delay)
            try:
                return await coro_factory()
            except TelegramRetryAfter:
                log.error("TG flood control: retry still rate-limited")
                raise

    async def tg_post(self, thread_id: int, html: str):
        return await self._safe(
            lambda: self.bot.send_message(
                chat_id=self.group_id,
                text=html,
                message_thread_id=thread_id,
                parse_mode=ParseMode.HTML,
            )
        )

    async def tg_send_photo(self, thread_id: int, url: str | InputFile, caption_html: str | None = None):
        return await self._safe(
            lambda: self.bot.send_photo(
                chat_id=self.group_id,
                photo=url,
                caption=caption_html,
                message_thread_id=thread_id,
                parse_mode=ParseMode.HTML,
            )
        )

    async def tg_replace_qr(self, png: bytes, caption_html: str) -> Optional[int]:
        """Publish the MAX login QR into the logs topic, replacing any previous one.

        Replaced rather than edited, and that is the point: every auth attempt
        gets a *different* QR link, the old one is dead within seconds, and
        Telegram cannot turn one photo into a different photo anyway (`edit_media`
        would still leave the stale code visible if it failed). Deleting first
        also means a stale QR can never be scanned by mistake -- and with it the
        promise that it still works.

        The current message id is persisted in `links`, not just cached, so a
        restart still finds and clears a QR left over from the previous process.
        A delete failure (no rights, already gone) is not fatal: the new QR still
        gets posted, which is the part that matters.
        """
        tid = await self.get_or_create_logs_feed_topic()
        if tid is None:
            return None
        row = await self.db.aget_link(QR_LOGIN_KEY)
        old_id = int(row["tg_topic_id"]) if row and row.get("tg_topic_id") else None
        if old_id:
            try:
                await self.bot.delete_message(chat_id=self.group_id, message_id=old_id)
                log.info("Deleted previous login QR message %s", old_id)
            except TelegramBadRequest as exc:
                log.debug("previous QR message %s not deletable: %s", old_id, exc)
            except Exception as exc:  # noqa: BLE001
                log.warning("could not delete previous QR message %s: %s", old_id, exc)
        msg = await self._safe(
            lambda: self.bot.send_photo(
                chat_id=self.group_id,
                photo=InputFile(BytesIO(png), filename="max-login-qr.png"),
                caption=caption_html,
                message_thread_id=tid,
                parse_mode=ParseMode.HTML,
            )
        )
        new_id = getattr(msg, "message_id", None)
        if new_id:
            await self.db.aadd_link(QR_LOGIN_KEY, new_id, "MAX login QR")
        return new_id

    async def tg_clear_qr(self) -> None:
        """Remove the login QR once it's been accepted (or abandoned).

        Leaving a spent QR in the channel invites someone to scan a dead code and
        assume the bridge is broken.
        """
        row = await self.db.aget_link(QR_LOGIN_KEY)
        old_id = int(row["tg_topic_id"]) if row and row.get("tg_topic_id") else None
        await self.db.aadd_link(QR_LOGIN_KEY, 0, "MAX login QR")
        if not old_id:
            return
        try:
            await self.bot.delete_message(chat_id=self.group_id, message_id=old_id)
        except Exception as exc:  # noqa: BLE001
            log.debug("could not clear QR message %s: %s", old_id, exc)

    async def tg_send_media_group(
        self, thread_id: int, urls: list[str], caption_html: str | None = None
    ):
        from aiogram.types import InputMediaPhoto
        # InputMediaPhoto is a frozen pydantic model -- caption/parse_mode
        # must be set at construction, not assigned afterwards (that raises
        # ValidationError: Instance is frozen).
        media = [
            InputMediaPhoto(
                media=u,
                caption=caption_html if i == 0 else None,
                parse_mode=ParseMode.HTML if i == 0 and caption_html else None,
            )
            for i, u in enumerate(urls)
        ]
        return await self._safe(
            lambda: self.bot.send_media_group(
                chat_id=self.group_id,
                media=media,
                message_thread_id=thread_id,
            )
        )

    async def tg_send_video(self, thread_id: int, url: str | InputFile, thumbnail: InputFile | None = None, caption_html: str | None = None):
        return await self._safe(
            lambda: self.bot.send_video(
                chat_id=self.group_id,
                video=url,
                thumbnail=thumbnail,
                caption=caption_html,
                message_thread_id=thread_id,
                parse_mode=ParseMode.HTML,
            )
        )

    async def tg_send_audio(self, thread_id: int, url: str, caption_html: str | None = None):
        return await self._safe(
            lambda: self.bot.send_audio(
                chat_id=self.group_id,
                audio=url,
                caption=caption_html,
                message_thread_id=thread_id,
                parse_mode=ParseMode.HTML,
            )
        )

    async def tg_send_document(self, thread_id: int, url: str, filename: str | None = None, caption_html: str | None = None):
        return await self._safe(
            lambda: self.bot.send_document(
                chat_id=self.group_id,
                document=url,
                caption=caption_html,
                message_thread_id=thread_id,
                parse_mode=ParseMode.HTML,
            )
        )

    async def tg_send_sticker(self, thread_id: int, url: str):
        return await self._safe(
            lambda: self.bot.send_sticker(
                chat_id=self.group_id,
                sticker=url,
                message_thread_id=thread_id,
            )
        )

    # Receipts may live outside the bridge group (FEEDBACK_CHAT_ID), so these
    # three take an explicit chat_id instead of assuming self.group_id.
    async def tg_post_to(
        self,
        chat_id: int,
        html: str,
        thread_id: int | None = None,
        reply_to: int | None = None,
    ):
        return await self._safe(
            lambda: self.bot.send_message(
                chat_id=chat_id,
                text=html,
                message_thread_id=thread_id,
                reply_to_message_id=reply_to,
                allow_sending_without_reply=True,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        )

    async def tg_edit_to(self, chat_id: int, message_id: int, html: str) -> bool:
        """Edit a message; returns False if Telegram rejected it as unchanged
        or gone (both are normal for a periodically-refreshed receipt)."""
        try:
            await self._safe(
                lambda: self.bot.edit_message_text(
                    html,
                    chat_id=chat_id,
                    message_id=message_id,
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                )
            )
            return True
        except TelegramBadRequest as exc:
            log.debug("receipt edit rejected (%s): %s", message_id, exc)
            return False

    async def tg_forward_to(
        self,
        chat_id: int,
        from_chat_id: int,
        message_id: int,
        thread_id: int | None = None,
    ):
        """Forward a message into `chat_id`, keeping its "from channel"
        attribution. Read-only with respect to the source: this never posts
        anything into `from_chat_id`."""
        return await self._safe(
            lambda: self.bot.forward_message(
                chat_id=chat_id,
                from_chat_id=from_chat_id,
                message_id=message_id,
                message_thread_id=thread_id,
            )
        )

    async def tg_reply(self, message: Any, text: str):
        try:
            return await message.reply(text, parse_mode=ParseMode.HTML, allow_sending_without_reply=True)
        except Exception as exc:  # noqa: BLE001
            log.error("tg_reply failed: %s", exc)
            raise

    # ---- MAX-side gateway -----------------------------------------------
    # Both senders return the MAX `Message` pymax hands back, so callers can
    # read its `.id` -- that's what forward receipts report as #maxMsgId and
    # what reaction updates are matched against (see app/receipts.py).
    async def max_send(self, max_chat_id, text: str):
        chat_id = self.db.coerce_chat_id(str(max_chat_id))
        return await self.max_client.send_message(chat_id=chat_id, text=text, notify=True)

    async def max_send_media(self, max_chat_id, attachment, caption: str | None = None):
        chat_id = self.db.coerce_chat_id(str(max_chat_id))
        return await self.max_client.send_message(
            chat_id=chat_id, text=caption, attachments=[attachment], notify=True
        )

    async def max_get_reactions(self, max_chat_id, max_message_ids: list[str]):
        """Batch-read reactions for messages in one MAX chat.

        Returns ``{message_id: ReactionInfo}``, or ``None`` when MAX wasn't
        actually asked (no client, not ready, non-numeric chat id) or the call
        failed -- callers must not treat that as "no reactions".
        """
        if self.max_client is None or not self.max_ready.is_set():
            return None
        chat_id = self.db.coerce_chat_id(str(max_chat_id))
        if not isinstance(chat_id, int) or not max_message_ids:
            return None
        try:
            return await self.max_client.get_reactions(
                chat_id=chat_id, message_ids=[str(m) for m in max_message_ids]
            )
        except Exception as exc:  # noqa: BLE001
            # WARNING, not debug: pymax's own logger gets no stdout handler here
            # (app/tg_logs.py only attaches the Telegram sink to it at
            # TG_LOG_LEVEL), so this is the only place a failing reaction read
            # becomes visible at all.
            log.warning("get_reactions(chat=%s, n=%d) failed: %s",
                        max_chat_id, len(max_message_ids), exc)
            return None

    # ---- MAX -> Telegram backfill on link/relink ---------------------------
    async def resolve_user_name(self, user_id):
        """Lazily fetch + cache a MAX user's full name."""
        try:
            uid = int(user_id)
        except (TypeError, ValueError):
            return str(user_id)
        if uid in self.user_names:
            return self.user_names[uid]
        if self.max_client is None:
            return str(uid)
        try:
            users = await self.max_client.fetch_users([uid]) or []
        except Exception as exc:  # noqa: BLE001
            log.debug("fetch_users(%s) failed: %s", uid, exc)
            return str(uid)
        for u in users:
            if u is not None and getattr(u, "id", None) == uid:
                self.user_names[uid] = self.user_full_name(u) or str(uid)
                return self.user_names[uid]
        return str(uid)

    async def query_user_presence(self, user_id):
        """Presence for a specific MAX user.

        Source of truth: the presence map loaded by CONTACT_PRESENCE
        (opcode 35, pulled in load_max_chats at login and refreshed by the
        poll loop) and live on_presence events, both cached by user id. On a
        cache miss we refresh the whole map (one CONTACT_PRESENCE request)
        and re-read. MAX has no per-user presence RPC and get_chat_members
        404s on personal chats, so this is the reliable path.
        """
        if self.max_client is None:
            return None
        try:
            uid = int(user_id)
        except (TypeError, ValueError):
            return None
        cached = self.presence.get(uid)
        if cached is not None:
            return cached
        await self.fetch_presence_map(extra_uids={uid})
        return self.presence.get(uid)

    async def get_or_create_presence_feed_topic(self) -> Optional[int]:
        if self.presence_feed_thread_id is not None:
            return self.presence_feed_thread_id
        row = await self.db.aget_link("__presence_feed__")
        if row:
            self.presence_feed_thread_id = row["tg_topic_id"]
            return self.presence_feed_thread_id
        try:
            topic = await self.tg_create_topic("MAX presence")
            self.presence_feed_thread_id = topic.message_thread_id
            await self.db.aadd_link(
                "__presence_feed__", self.presence_feed_thread_id, "MAX presence"
            )
            return self.presence_feed_thread_id
        except Exception as exc:  # noqa: BLE001
            log.error("presence feed topic create failed: %s", exc)
            return None

    async def note_connectivity(self, text: str) -> None:
        """Post a connectivity/auth notice into the dedicated 'MAX logs' topic,
        keeping the presence topic strictly for presence."""
        stamp = self._fmt_time(time.time()) or ""
        prefix = f"⚡ <code>{stamp}</code> · " if stamp else "⚡ "
        await self._post_to_logs(prefix + text)

    async def tg_log_feed(self, text: str) -> None:
        """Sink for forwarded WARNING/ERROR logs (app/tg_logs.py)."""
        stamp = self._fmt_time(time.time()) or ""
        prefix = f"📝 <code>{stamp}</code>\n" if stamp else ""
        await self._post_to_logs(prefix + text)

    async def _post_to_logs(self, text: str) -> None:
        """Post into the 'MAX logs' topic; recreates the topic if deleted."""
        for attempt in range(2):
            tid = await self.get_or_create_logs_feed_topic()
            if tid is None:
                return
            try:
                await self.tg_post(tid, text)
                return
            except TelegramBadRequest as exc:
                if "message thread not found" not in str(exc).lower():
                    return  # drop silently; retrying risks loops
                if attempt > 0:
                    return
                log.warning("logs topic deleted; recreating")
                self.logs_feed_thread_id = None
                await self.db.aadd_link("__logs_feed__", 0, "MAX logs")
            except Exception:  # noqa: BLE001
                return

    async def get_or_create_channel_forwards_topic(
        self, tg_channel_id: int, channel_title: Optional[str] = None
    ) -> Optional[int]:
        """One receipts topic per source channel, created on first use.

        Named after the channel so the forum reads as one thread per feed.
        Falls back to the shared "MAX forwards" topic if creation fails (e.g.
        the group hit Telegram's forum-topic limit), so a receipt is never
        lost just because its own topic couldn't be made.
        """
        key = int(tg_channel_id)
        cached = self.forward_feed_threads.get(key)
        if cached is not None:
            return cached
        row = await self.db.aget_link(forwards_feed_key(key))
        if row and row.get("tg_topic_id"):
            self.forward_feed_threads[key] = int(row["tg_topic_id"])
            return self.forward_feed_threads[key]
        name = f"MAX forwards: {channel_title}" if channel_title else f"MAX forwards {key}"
        try:
            topic = await self.tg_create_topic(name)
        except Exception as exc:  # noqa: BLE001
            log.error("forwards topic create failed for channel %s: %s", key, exc)
            return await self.get_or_create_forwards_feed_topic()
        self.forward_feed_threads[key] = topic.message_thread_id
        await self.db.aadd_link(forwards_feed_key(key), topic.message_thread_id, name)
        return self.forward_feed_threads[key]

    async def get_or_create_forwards_feed_topic(self) -> Optional[int]:
        """Shared receipts topic: the pre-split home of every receipt, now only
        a fallback for when a per-channel topic can't be created."""
        if self.forwards_feed_thread_id is not None:
            return self.forwards_feed_thread_id
        row = await self.db.aget_link(FORWARDS_FEED_KEY)
        if row and row.get("tg_topic_id"):
            self.forwards_feed_thread_id = int(row["tg_topic_id"])
            return self.forwards_feed_thread_id
        try:
            topic = await self.tg_create_topic("MAX forwards")
            self.forwards_feed_thread_id = topic.message_thread_id
            await self.db.aadd_link(
                FORWARDS_FEED_KEY, self.forwards_feed_thread_id, "MAX forwards"
            )
            return self.forwards_feed_thread_id
        except Exception as exc:  # noqa: BLE001
            log.error("forwards feed topic create failed: %s", exc)
            return None

    async def get_or_create_logs_feed_topic(self) -> Optional[int]:
        if self.logs_feed_thread_id is not None:
            return self.logs_feed_thread_id
        row = await self.db.aget_link("__logs_feed__")
        if row and row.get("tg_topic_id"):
            self.logs_feed_thread_id = int(row["tg_topic_id"])
            return self.logs_feed_thread_id
        try:
            topic = await self.tg_create_topic("MAX logs")
            self.logs_feed_thread_id = topic.message_thread_id
            await self.db.aadd_link(
                "__logs_feed__", self.logs_feed_thread_id, "MAX logs"
            )
            return self.logs_feed_thread_id
        except Exception as exc:  # noqa: BLE001
            log.error("logs feed topic create failed: %s", exc)
            return None


    async def on_presence_update(self, user_id, presence) -> None:
        """Cache an on_presence event; the live message picks it up on next edit.

        Never raises: a failing presence feed must not break the MAX dispatcher.
        on_presence events are sparse for this account, so most presence data
        comes from the CONTACT_PRESENCE poll loop. Live events are only cached
        for linked 1:1 peers (others are ignored), keeping the cache scoped.
        """
        try:
            uid = int(user_id)
        except (TypeError, ValueError):
            return
        if uid not in await self.linked_peer_user_ids():
            return
        self.presence[uid] = presence
        log.info(
            "presence event uid=%s status=%s seen=%s",
            uid,
            getattr(presence, "status", None),
            getattr(presence, "seen", None),
        )
        self._presence_dirty = True

    async def fetch_max_history(self, max_chat_id, count: int = HISTORY_LIMIT):
        """Recent messages from a MAX chat (oldest first)."""
        if self.max_client is None:
            return []
        chat_id = self.db.coerce_chat_id(str(max_chat_id))
        if not isinstance(chat_id, int):
            return []
        try:
            msgs = await self.max_client.fetch_history(
                chat_id=chat_id, backward=min(count, 50)
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("fetch_history(%s) failed: %s", max_chat_id, exc)
            return []
        msgs = list(msgs)[-count:]
        msgs.sort(key=lambda m: getattr(m, "time", 0))
        return msgs

    async def tg_forward_max_msg(self, thread_id: int, sender_name: str, message):
        """Forward one MAX message (text/photo) into a Telegram topic."""
        text = message.text or ""
        attaches = message.attaches or []
        when = self._fmt_time(getattr(message, "time", None))
        stamp = f' <code>{when}</code>' if when else ""
        header = f"<b>{sender_name}</b>{stamp}:\n\n" if sender_name else ""
        photo = next(
            (
                a
                for a in attaches
                if isinstance(a, PhotoAttachment) and getattr(a, "base_url", None)
            ),
            None,
        )
        if photo is not None:
            caption = (header + text) if text else None
            await self.tg_send_photo(thread_id, photo.base_url, caption_html=caption)
        elif text:
            await self.tg_post(thread_id, header + text)
        elif attaches:
            kinds = ", ".join(str(getattr(a, "type", "?")) for a in attaches)
            await self.tg_post(thread_id, header + f"<i>(вложение: {kinds})</i>")
        else:
            await self.tg_post(thread_id, header + "<i>(сообщение без текста)</i>")

    @staticmethod
    def _fmt_time(unix_ts) -> str | None:
        try:
            t = int(unix_ts)
        except (TypeError, ValueError):
            return None
        if t > 1_000_000_000_000:  # миллисекунды -> секунды
            t //= 1000
        if t < 0:
            return None
        return datetime.fromtimestamp(t).strftime("%d.%m %H:%M")

    async def tg_backfill_history(self, thread_id: int, max_chat_id, count: int = HISTORY_LIMIT) -> int:
        """Pull recent MAX history into a Telegram topic. Returns posts count."""
        msgs = await self.fetch_max_history(max_chat_id, count=count)
        if not msgs:
            await self.tg_post(
                thread_id,
                "⚠️ История сообщений недоступна (MAX вернул пусто/ошибку).",
            )
            return 0
        posted = 0
        for m in msgs:
            name = await self.sender_name(getattr(m, "sender", None), self.max_client)
            await self.tg_forward_max_msg(thread_id, name or "MAX", m)
            posted += 1
        return posted
