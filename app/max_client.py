from pymax import Client, Message, PresenceEvent, ReactionUpdateEvent, ExtraConfig, SyncOverrides
import aiohttp
from aiogram.types import BufferedInputFile
from pymax.protocol.enums import Opcode
from pymax.types import VideoRequest
from pymax.types import PhotoAttachment, VideoAttachment, AudioAttachment, FileAttachment, StickerAttachment

from app import receipts
from app.auth_flow import BridgeAuthFlow, TelegramQrHandler
from app.logger import log
from app.context import Context

MAX_NO_FORWARD_TAG = "#frommax"



TG_BOT_UPLOAD_LIMIT = 50 * 1024 * 1024


async def _resolve_max_video_url(ctx: Context, chat_id: int, message_id, v: VideoAttachment) -> str | None:
    """Ask MAX for the video's mp4 URL.

    The web client's VIDEO_PLAY request also carries the attachment `token`,
    which pymax's own `get_video_by_id` omits, so try the token form first and
    fall back to it.
    """
    client = ctx.max_client
    url = None
    try:
        resp = await client._app.invoke(
            Opcode.VIDEO_PLAY,
            {"videoId": v.video_id, "token": v.token, "chatId": chat_id, "messageId": message_id},
        )
        req = VideoRequest.model_validate(resp.payload) if resp.payload else None
        url = req.url if req else None
    except Exception:
        log.warning("MAX VIDEO_PLAY (with token) failed chat=%s msg=%s", chat_id, message_id, exc_info=True)
    if not url:
        try:
            req = await client.get_video_by_id(chat_id, message_id, v.video_id)
            url = req.url if req else None
        except Exception:
            log.warning("MAX get_video_by_id failed chat=%s msg=%s", chat_id, message_id, exc_info=True)
    return url


async def _download_max_video(url: str, video_id) -> bytes | None:
    """Fetch the mp4 ourselves, for when Telegram can't (the URL carries `srcIp=`,
    >20MB, ...). Bot uploads are capped at 50MB."""
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=300)) as session:
            async with session.get(url) as r:
                r.raise_for_status()
                if (r.content_length or 0) > TG_BOT_UPLOAD_LIMIT:
                    log.warning("MAX video %s too big for bot upload (%s bytes)", video_id, r.content_length)
                    return None
                data = await r.read()
        return data if len(data) <= TG_BOT_UPLOAD_LIMIT else None
    except Exception:
        log.warning("MAX video download failed video_id=%s", video_id, exc_info=True)
        return None

async def _thumbnail_input(url: str | None, video_id) -> BufferedInputFile | None:
    """Bot API only takes a thumbnail as an upload (a URL str fails validation), and
    Telegram often can't fetch MAX's CDN URLs itself, so pull the jpg ourselves."""
    if not url:
        return None
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
            async with session.get(url) as r:
                r.raise_for_status()
                return BufferedInputFile(await r.read(), filename=f"{video_id}.jpg")
    except Exception:
        log.warning("MAX video thumbnail download failed video_id=%s", video_id, exc_info=True)
        return None


def _inject_no_forward_tag(text: str, sent: bool) -> str:
    """Append the no-forward tag if something was already sent."""
    if sent:
        return f"{text}\n\n{MAX_NO_FORWARD_TAG}"
    return text


def build_max_client(ctx: Context) -> Client:
    auth_flow = BridgeAuthFlow(
        ctx=ctx,
        coordinator=ctx.auth,
        qr_handler=TelegramQrHandler(ctx),
        sms=ctx.sms,
    )
    client = Client(
        phone=ctx.settings.max_phone,
        session_name=ctx.settings.max_session_name,
        work_dir=ctx.settings.max_work_dir,
        sms_code_provider=ctx.sms,
        # Only ever consulted when the session store comes back empty, so this
        # cannot disturb an account that is already logged in.
        auth_flow=auth_flow,
        # Force a fresh presence (online/last-seen) snapshot on every login,
        # even with a cached session. Chats still load from the saved sync marker.
        extra_config=ExtraConfig(sync=SyncOverrides(presence_sync=-1)),
    )

    @client.on_start()
    async def _on_start(c: Client) -> None:
        ctx.max_client = c
        ctx.max_ready.set()
        # Auth flow completed (or cached session worked): close any pending
        # SMS-request session so /sms can't submit codes into the void.
        ctx.sms.reset()
        if ctx.max_started and not ctx.max_disconnected:
            # Reconnect after a clean disconnect (pymax re-enters on_start).
            ctx.max_disconnected = False
            log.info("MAX client reconnected")
            await ctx.note_connectivity("✅ MAX переподключён к серверу.")
        elif ctx.max_started and ctx.max_disconnected:
            ctx.max_disconnected = False
            log.info("MAX client reconnected (after disconnect)")
            await ctx.note_connectivity("✅ MAX переподключён к серверу.")
        else:
            ctx.max_started = True
        profile = c.me
        contact = getattr(profile, "contact", None) if profile else None
        ctx.self_user_id = getattr(contact, "id", None)
        ctx.max_owner_name = (
            getattr(getattr(contact, "name", None), "name", None)
            or getattr(contact, "phone", None)
            or str(getattr(contact, "id", "MAX"))
        )
        await ctx.load_max_chats()
        # Eagerly create (or reuse) the live presence-feed topic so it exists
        # even before the first post-grace presence event.
        try:
            await ctx.get_or_create_presence_feed_topic()
        except Exception as exc:  # noqa: BLE001
            log.warning("presence feed topic init failed: %s", exc)
        # Suppress the initial presence-snapshot burst in the live feed for a
        # short window after login; on_presence_update still caches everything.
        # Seed + go live via the CONTACT_PRESENCE poll loop (on_presence events
        # are sparse for this account). The loop posts a snapshot after the
        # grace window, then refreshes + mirrors changes every
        # PRESENCE_POLL_INTERVAL seconds.
        ctx.start_presence_poll()
        print(
            f"[MAX] logged in as {ctx.max_owner_name} | "
            f"chats: {len(ctx.max_chats)} | "
            f"SMS code requests are injected via Telegram: /sms <code>"
        )
        log.info("MAX client started (owner=%s, chats=%d)", ctx.max_owner_name, len(ctx.max_chats))

    @client.on_disconnect()
    async def _on_disconnect(exception: Exception, reconnect: bool, delay: float) -> None:
        # MAX transport dropped. Surface it to the Telegram presence feed and
        # mark the client down so /status reflects the outage instead of
        # silently retrying for minutes.
        ctx.max_disconnected = True
        ctx.max_ready.clear()
        # Clear stale presence cache so we don't show misleading "last seen"
        # while MAX is disconnected.
        ctx.presence.clear()
        ctx._presence_dirty = True  # force refresh on reconnect
        log.warning("MAX disconnected: %s (reconnect=%s in %ss)", exception, reconnect, delay)
        await ctx.note_connectivity(
            "⚠️ MAX связь потеряна с сервером; пытаюсь переподключиться…"
        )

    @client.on_presence()
    async def _on_presence(event: PresenceEvent, c: Client) -> None:
        await ctx.on_presence_update(event.user_id, event.presence)

    @client.on_reaction_update()
    async def _on_reaction_update(event: ReactionUpdateEvent, c: Client) -> None:
        # Reactions on messages the bridge forwarded from a TG channel are
        # mirrored onto that forward's receipt; anything else is ignored (the
        # lookup in app/receipts.py simply finds no receipt).
        await receipts.handle_reaction_event(ctx, event)

    @client.on_error()
    async def _on_error(exc: Exception, err_ctx) -> None:
        log.error("MAX handler error: %s", exc, exc_info=exc)

    @client.on_message()
    async def _on_message(message: Message, c: Client) -> None:
        chat_id = message.chat_id
        if chat_id is None:
            log.info("MAX->TG: message without chat_id, skipping")
            return

        sender_id = message.sender
        log.info("MAX->TG: received message chat_id=%s sender=%s text=%r", chat_id, sender_id, (message.text or "")[:50])

        # Check if this is our own message (sent by the bot) - could be a roundtrip
        # from the channel forwarder. We still process it because we want
        # channel forwarder messages to come back to the linked TG topic.
        # The TG->MAX handler prevents loops by skipping commands and bot messages.
        try:
            sender_name = await ctx.sender_name(sender_id, c)
        except Exception as exc:  # noqa: BLE001
            log.debug("sender_name failed: %s", exc)
            sender_name = str(sender_id) if sender_id is not None else "MAX"

        link = await ctx.db.aget_link(chat_id)
        created = False
        if link is None:
            chat_title = ctx.name_for(chat_id, fallback=sender_name)
            log.info("MAX->TG: no link for chat_id=%s, creating topic (title=%s)", chat_id, chat_title)
            try:
                topic = await ctx.tg_create_topic(chat_title)
            except Exception as exc:  # noqa: BLE001
                log.error("Failed to auto-create topic for MAX chat %s: %s", chat_id, exc)
                return
            link = await ctx.db.aadd_link(chat_id, topic.message_thread_id, chat_title)
            thread_id = topic.message_thread_id
            created = True
            await ctx.tg_post(
                thread_id,
                f"🔗 <b>{chat_title}</b> привязан к MAX‑чату <code>{chat_id}</code>. "
                "Сообщения из Telegram сюда пересылаются туда.",
            )
        else:
            thread_id = link["tg_topic_id"]
            log.info("MAX->TG: existing link for chat_id=%s -> topic=%s", chat_id, thread_id)

        text = message.text or ""
        attaches = message.attaches or []
        photos = [
            a.base_url for a in attaches
            if isinstance(a, PhotoAttachment) and getattr(a, "base_url", None)
        ]
        videos = [
            a for a in attaches
            if isinstance(a, VideoAttachment) and getattr(a, "thumbnail", None)
        ]
        audios = [
            a for a in attaches
            if isinstance(a, AudioAttachment) and getattr(a, "url", None)
        ]
        files = [
            a for a in attaches
            if isinstance(a, FileAttachment) and getattr(a, "token", None)
        ]
        stickers = [
            a for a in attaches
            if isinstance(a, StickerAttachment) and getattr(a, "url", None)
        ]

        header = f"<b>{sender_name}</b> <code>{sender_id}</code>{ctx.with_presence(sender_id)}:\n\n"
        sent = False
        caption = (header + text) if text else None

        if photos:
            caption = _inject_no_forward_tag(caption or "", sent) if caption else None
            if len(photos) == 1:
                await ctx.tg_send_photo(thread_id, photos[0], caption_html=caption)
            else:
                await ctx.tg_send_media_group(thread_id, photos, caption_html=caption)
            sent = True

        for v in videos:
            caption = _inject_no_forward_tag(caption or "", sent) if caption else None
            video_url = await _resolve_max_video_url(ctx, chat_id, message.id, v)
            delivered = False
            if video_url:
                # Cheapest first: let Telegram's servers pull the URL. If MAX's signed
                # URL is IP-bound or too big for that, upload the bytes ourselves.
                try:
                    await ctx.tg_send_video(thread_id, video_url, caption_html=caption)
                    delivered = True
                except Exception as e:
                    log.info("TG send_video by URL failed (%s: %s), uploading bytes instead", type(e).__name__, e, exc_info=True)
                if not delivered and (data := await _download_max_video(video_url, v.video_id)):
                    try:
                        await ctx.tg_send_video(
                            thread_id, BufferedInputFile(data, filename=f"{v.video_id}.mp4"),
                            thumbnail=await _thumbnail_input(v.thumbnail, v.video_id), caption_html=caption,
                        )
                        delivered = True
                    except Exception:
                        log.warning("TG send_video upload failed", exc_info=True)
            if not delivered:
                # Nothing worked (lookup failed, >50MB, ...): the preview beats nothing.
                await ctx.tg_send_photo(
                    thread_id, await _thumbnail_input(v.thumbnail, v.video_id) or v.thumbnail,
                    caption_html=caption,
                )
            sent = True
            caption = None  # only caption on first media

        for a in audios:
            caption = _inject_no_forward_tag(caption or "", sent) if caption else None
            await ctx.tg_send_audio(thread_id, a.url, caption_html=caption)
            sent = True
            caption = None

        for f in files:
            caption = _inject_no_forward_tag(caption or "", sent) if caption else None
            download_url = f"https://max-api.vk.com/attachments/download/{f.token}?format=json"
            await ctx.tg_send_document(thread_id, download_url, caption_html=caption)
            sent = True
            caption = None

        for s in stickers:
            await ctx.tg_send_sticker(thread_id, s.url)
            sent = True

        if text and not sent:
            await ctx.tg_post(thread_id, _inject_no_forward_tag(header + text, sent))
            sent = True
        if not sent:
            await ctx.tg_post(thread_id, _inject_no_forward_tag(header + "<i>(вложение без текста)</i>", sent))

        if created:
            log.info("MAX msg chat=%s (new) -> tg topic=%s", chat_id, thread_id)
        else:
            log.debug("MAX msg chat=%s -> tg topic=%s", chat_id, thread_id)

    return client
