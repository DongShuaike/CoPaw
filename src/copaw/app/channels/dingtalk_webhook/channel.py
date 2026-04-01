# -*- coding: utf-8 -*-
"""DingTalk Webhook Channel.

Receives messages via HTTP POST callback (DingTalk enterprise internal robot
HTTP mode) and replies via sessionWebhook.  Unlike the stream-based DingTalk
channel, no SDK is needed and no long-lived connection is maintained.

Message flow:
  1. DingTalk POSTs to <webhook_path> (default /api/dingtalk-webhook/message)
  2. _handle_request validates the 'token' header and parses the body
  3. native dict is enqueued via _enqueue() — we return {"errcode": 0} immediately
  4. ChannelManager drives the agent; send_content_parts() POSTs the reply to
     the stored sessionWebhook URL using HMAC-SHA256 signing
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import time
import urllib.parse
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Optional,
)

import aiohttp
from fastapi import Request
from fastapi.responses import JSONResponse
from agentscope_runtime.engine.schemas.agent_schemas import (
    AudioContent,
    FileContent,
    ImageContent,
    TextContent,
    VideoContent,
)

from ..base import (
    BaseChannel,
    ContentType,
    OnReplySent,
    OutgoingContentPart,
    ProcessHandler,
)
from ..dingtalk.content_utils import (
    short_session_id_from_conversation_id,
    dingtalk_content_from_type,
)
from ..dingtalk import markdown as dingtalk_markdown
from ....config.utils import get_config_path
from .constants import (
    WEBHOOK_DEFAULT_PATH,
    SESSION_ID_SUFFIX_LEN,
    DINGTALK_TYPE_MAPPING,
    SESSION_WEBHOOK_EXPIRY_SAFETY_MARGIN_MS,
)

if TYPE_CHECKING:
    from agentscope_runtime.engine.schemas.agent_schemas import AgentRequest

logger = logging.getLogger(__name__)


class DingTalkWebhookChannel(BaseChannel):
    """DingTalk Webhook Channel: HTTP callback → enqueue → sessionWebhook reply.

    Configures an enterprise internal robot in HTTP callback mode on the
    DingTalk Open Platform.  Set the robot's callback URL to:
        https://<your-server><webhook_path>

    Authentication: the incoming request must carry a ``token`` header whose
    value equals (or is a prefix-match of) the configured ``secret_key``.
    Replies are signed with HMAC-SHA256 using the same ``secret_key``.
    """

    channel = "dingtalk_webhook"

    # Keys excluded when building serialisable channel_meta
    _NON_SERIALIZABLE_META_KEYS = ("reply_future", "reply_loop", "incoming_raw")

    def __init__(
        self,
        process: ProcessHandler,
        enabled: bool,
        secret_key: str,
        access_token: str = "",
        webhook_path: str = WEBHOOK_DEFAULT_PATH,
        message_type: str = "markdown",
        bot_prefix: str = "",
        media_dir: str = "",
        workspace_dir: Optional[Path] = None,
        on_reply_sent: OnReplySent = None,
        show_tool_details: bool = True,
        filter_tool_messages: bool = False,
        dm_policy: str = "open",
        group_policy: str = "open",
        allow_from: Optional[List[str]] = None,
        deny_message: str = "",
        filter_thinking: bool = False,
        require_mention: bool = False,
    ):
        super().__init__(
            process=process,
            on_reply_sent=on_reply_sent,
            show_tool_details=show_tool_details,
            filter_tool_messages=filter_tool_messages,
            filter_thinking=filter_thinking,
            dm_policy=dm_policy,
            group_policy=group_policy,
            allow_from=allow_from or [],
            deny_message=deny_message,
            require_mention=require_mention,
        )
        self.enabled = enabled
        self.secret_key = secret_key
        self.access_token = access_token
        self.webhook_path = (webhook_path or WEBHOOK_DEFAULT_PATH).strip()
        if not self.webhook_path.startswith("/api/"):
            logger.warning(
                "dingtalk_webhook: webhook_path %r does not start with /api/; "
                "the SPA catch-all may intercept it.  "
                "Recommend using /api/dingtalk-webhook/...",
                self.webhook_path,
            )
        self.message_type = message_type or "markdown"
        self.bot_prefix = bot_prefix or ""
        self._media_dir = Path(media_dir) if media_dir else None
        self._workspace_dir = workspace_dir

        # Persistent store: webhook_key → {webhook, expired_time, conversation_id, ...}
        self._session_webhook_store: Dict[str, Dict[str, Any]] = {}

        self._http: Optional[aiohttp.ClientSession] = None
        self._route_registered = False

    # ------------------------------------------------------------------
    # Factory constructors
    # ------------------------------------------------------------------

    @classmethod
    def from_config(
        cls,
        process: ProcessHandler,
        config: Any,
        on_reply_sent: OnReplySent = None,
        show_tool_details: bool = True,
        filter_tool_messages: bool = False,
        filter_thinking: bool = False,
        workspace_dir: Optional[Path] = None,
    ) -> "DingTalkWebhookChannel":
        """Construct from DingTalkWebhookConfig."""
        return cls(
            process=process,
            enabled=config.enabled,
            secret_key=config.secret_key or "",
            access_token=getattr(config, "access_token", "") or "",
            webhook_path=getattr(config, "webhook_path", WEBHOOK_DEFAULT_PATH) or WEBHOOK_DEFAULT_PATH,
            message_type=getattr(config, "message_type", "markdown") or "markdown",
            bot_prefix=config.bot_prefix or "",
            media_dir=getattr(config, "media_dir", "") or "",
            workspace_dir=workspace_dir,
            on_reply_sent=on_reply_sent,
            show_tool_details=show_tool_details,
            filter_tool_messages=filter_tool_messages,
            filter_thinking=filter_thinking,
            dm_policy=config.dm_policy or "open",
            group_policy=config.group_policy or "open",
            allow_from=config.allow_from or [],
            deny_message=config.deny_message or "",
            require_mention=config.require_mention,
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        if not self.enabled:
            logger.debug("dingtalk_webhook channel disabled")
            return
        if not self.secret_key:
            raise RuntimeError(
                "dingtalk_webhook: secret_key is required when channel is enabled."
            )
        self._load_session_webhook_store_from_disk()
        self._http = aiohttp.ClientSession()
        self._register_fastapi_route()
        logger.info(
            "dingtalk_webhook channel started: path=%s",
            self.webhook_path,
        )

    async def stop(self) -> None:
        if not self.enabled:
            return
        if self._http is not None:
            await self._http.close()
            self._http = None
        logger.info("dingtalk_webhook channel stopped")

    def _register_fastapi_route(self) -> None:
        """Register POST route on the shared FastAPI app."""
        if self._route_registered:
            return
        from .._shared_app import get_shared_app

        app = get_shared_app()
        if app is None:
            logger.warning(
                "dingtalk_webhook: shared FastAPI app not available; "
                "inbound webhook route NOT registered. "
                "Ensure _app.py calls set_shared_app(app)."
            )
            return

        channel_ref = self  # closure

        async def _handler(request: Request) -> JSONResponse:
            return await channel_ref._handle_request(request)

        app.add_api_route(
            self.webhook_path,
            _handler,
            methods=["POST"],
            include_in_schema=False,
        )
        self._route_registered = True
        logger.info(
            "dingtalk_webhook: registered POST route at %s",
            self.webhook_path,
        )

    # ------------------------------------------------------------------
    # Inbound request handling
    # ------------------------------------------------------------------

    async def _handle_request(self, request: Request) -> JSONResponse:
        """FastAPI handler: authenticate, parse, enqueue, ACK."""
        # --- authentication ---
        if self.secret_key:
            token = request.headers.get("token", "")
            if not self._verify_token(token):
                logger.warning(
                    "dingtalk_webhook: invalid token header, rejecting request"
                )
                return JSONResponse(
                    {"errcode": 401, "errmsg": "Unauthorized"},
                    status_code=401,
                )

        try:
            body = await request.json()
        except Exception:
            logger.warning("dingtalk_webhook: failed to parse JSON body")
            return JSONResponse(
                {"errcode": 400, "errmsg": "Bad Request"},
                status_code=400,
            )

        try:
            await self._process_inbound(body)
        except Exception:
            logger.exception("dingtalk_webhook: error processing inbound message")
            return JSONResponse(
                {"errcode": 500, "errmsg": "Internal error"},
                status_code=500,
            )

        return JSONResponse({"errcode": 0, "errmsg": "ok"})

    def _verify_token(self, token: str) -> bool:
        """Check token header against secret_key.

        DingTalk sends the configured outgoing token in the 'token' header.
        We accept if the secret_key starts with the supplied token (mirrors
        the thirdparty openclaw-channel-dingtalk-bot behaviour).
        """
        if not token:
            return False
        return self.secret_key.startswith(token)

    async def _process_inbound(self, body: Dict[str, Any]) -> None:
        """Parse body, build native dict, enqueue."""
        msgtype = str(body.get("msgtype") or "").lower().strip()
        msg_id = str(body.get("msgId") or body.get("msg_id") or "").strip()
        conversation_id = str(
            body.get("conversationId") or body.get("conversation_id") or ""
        ).strip()
        conversation_type = str(
            body.get("conversationType") or body.get("conversation_type") or "1"
        ).strip()
        is_group = conversation_type == "2"

        sender_id_raw = str(body.get("senderId") or body.get("sender_id") or "").strip()
        sender_nick = str(
            body.get("senderNick") or body.get("sender_nick") or ""
        ).strip()
        suffix = sender_id_raw[-4:] if len(sender_id_raw) >= 4 else sender_id_raw
        sender = f"{sender_nick or 'unknown'}#{suffix or '????'}"

        if not sender_id_raw and not sender_nick:
            logger.debug("dingtalk_webhook: skipping message with no sender info")
            return

        # Parse content parts
        content_parts = self._parse_message_body(body, msgtype)
        if not content_parts:
            logger.debug(
                "dingtalk_webhook: no content_parts from msgtype=%s, skipping",
                msgtype,
            )
            return

        # Allowlist check
        allowed, error_msg = self._check_allowlist(sender, is_group)
        if not allowed:
            logger.info(
                "dingtalk_webhook allowlist blocked: sender=%s is_group=%s",
                sender,
                is_group,
            )
            # Reply with deny message via sessionWebhook
            sw = body.get("sessionWebhook") or body.get("session_webhook")
            if sw and error_msg:
                await self._send_via_session_webhook(
                    sw,
                    self.bot_prefix + error_msg,
                    body,
                )
            return

        # Mention check
        is_in_at_list = bool(body.get("isInAtList") or body.get("is_in_at_list"))
        meta_for_mention: Dict[str, Any] = {}
        if is_in_at_list:
            meta_for_mention["bot_mentioned"] = True
        if not self._check_group_mention(is_group, meta_for_mention):
            logger.debug(
                "dingtalk_webhook: group message without mention, skipping "
                "(require_mention=True)"
            )
            return

        # Session webhook
        sw = body.get("sessionWebhook") or body.get("session_webhook")
        sw_exp = body.get("sessionWebhookExpiredTime") or body.get(
            "session_webhook_expired_time"
        )

        # Build meta
        meta: Dict[str, Any] = {
            "conversation_type": "group" if is_group else "dm",
            "is_group": is_group,
            "sender_staff_id": str(
                body.get("senderStaffId") or body.get("sender_staff_id") or ""
            ),
        }
        if conversation_id:
            meta["conversation_id"] = conversation_id
        if msg_id:
            meta["message_id"] = msg_id
        if is_in_at_list:
            meta["bot_mentioned"] = True
        if sw:
            meta["session_webhook"] = sw
        if sw_exp is not None:
            meta["session_webhook_expired_time"] = int(sw_exp)

        native: Dict[str, Any] = {
            "channel_id": self.channel,
            "sender_id": sender,
            "content_parts": content_parts,
            "meta": meta,
        }
        if msg_id:
            native["message_id"] = msg_id
        if sw:
            native["session_webhook"] = sw

        logger.info(
            "dingtalk_webhook recv: sender=%s is_group=%s has_sw=%s "
            "msg_id=%r parts=%d",
            sender,
            is_group,
            bool(sw),
            msg_id or "(none)",
            len(content_parts),
        )

        if self._enqueue:
            self._enqueue(native)
        else:
            logger.warning("dingtalk_webhook: _enqueue not set, message dropped")

    def _parse_message_body(
        self,
        body: Dict[str, Any],
        msgtype: str,
    ) -> List[Any]:
        """Parse DingTalk message body into runtime content parts."""
        content_parts: List[Any] = []

        if msgtype == "text":
            text_obj = body.get("text") or {}
            text = str(text_obj.get("content") or "").strip()
            if text:
                content_parts.append(TextContent(type=ContentType.TEXT, text=text))

        elif msgtype == "richtext":
            content_obj = body.get("content") or {}
            rich_list = content_obj.get("richText") or content_obj.get("rich_text") or []
            for item in rich_list:
                if not isinstance(item, dict):
                    continue
                item_text = item.get("text") or item.get("content")
                if item_text is not None:
                    stripped = str(item_text).strip()
                    if stripped:
                        content_parts.append(
                            TextContent(type=ContentType.TEXT, text=stripped)
                        )
                # Picture/file items: record as placeholder text
                dl_code = (
                    item.get("downloadCode")
                    or item.get("download_code")
                    or item.get("pictureDownloadCode")
                    or item.get("picture_download_code")
                )
                if dl_code:
                    item_type = DINGTALK_TYPE_MAPPING.get(
                        item.get("type", "file"), item.get("type", "file")
                    )
                    content_parts.append(
                        TextContent(
                            type=ContentType.TEXT,
                            text=f"[{item_type}: download_code={dl_code}]",
                        )
                    )

        elif msgtype == "picture":
            content_obj = body.get("content") or {}
            dl_code = (
                content_obj.get("downloadCode") or content_obj.get("download_code")
            )
            if dl_code:
                content_parts.append(
                    TextContent(
                        type=ContentType.TEXT,
                        text=f"[image: download_code={dl_code}]",
                    )
                )

        elif msgtype == "file":
            content_obj = body.get("content") or {}
            dl_code = (
                content_obj.get("downloadCode") or content_obj.get("download_code")
            )
            fname = (
                content_obj.get("fileName")
                or content_obj.get("file_name")
                or "file"
            )
            if dl_code:
                content_parts.append(
                    TextContent(
                        type=ContentType.TEXT,
                        text=f"[file: {fname}, download_code={dl_code}]",
                    )
                )

        else:
            # Unknown / unsupported type — try top-level 'text' field as fallback
            fallback = str(
                (body.get("text") or {}).get("content") or body.get("content") or ""
            ).strip()
            if fallback:
                content_parts.append(
                    TextContent(type=ContentType.TEXT, text=fallback)
                )
            else:
                logger.debug(
                    "dingtalk_webhook: unsupported msgtype=%s, skipping", msgtype
                )

        return content_parts

    # ------------------------------------------------------------------
    # AgentRequest construction
    # ------------------------------------------------------------------

    def resolve_session_id(
        self,
        sender_id: str,
        channel_meta: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Use last N chars of conversation_id as session_id."""
        meta = channel_meta or {}
        cid = meta.get("conversation_id")
        if cid:
            return short_session_id_from_conversation_id(cid)
        return f"{self.channel}:{sender_id}"

    def to_handle_from_target(self, *, user_id: str, session_id: str) -> str:
        return f"dingtalk_webhook:sw:{session_id}"

    def build_agent_request_from_native(
        self,
        native_payload: Any,
    ) -> "AgentRequest":
        """Convert native dict to AgentRequest."""
        payload = native_payload if isinstance(native_payload, dict) else {}
        channel_id = payload.get("channel_id") or self.channel
        sender_id = payload.get("sender_id") or ""
        content_parts = payload.get("content_parts") or []
        meta = dict(payload.get("meta") or {})
        if payload.get("session_webhook"):
            meta["session_webhook"] = payload["session_webhook"]
        session_id = self.resolve_session_id(sender_id, meta)
        request = self.build_agent_request_from_user_content(
            channel_id=channel_id,
            sender_id=sender_id,
            session_id=session_id,
            content_parts=content_parts,
            channel_meta=meta,
        )
        serializable_meta = {
            k: v
            for k, v in meta.items()
            if k not in self._NON_SERIALIZABLE_META_KEYS
        }
        setattr(request, "channel_meta", serializable_meta)
        return request

    # ------------------------------------------------------------------
    # Session webhook persistence
    # ------------------------------------------------------------------

    def _session_webhook_store_path(self) -> Path:
        if self._workspace_dir:
            return self._workspace_dir / "dingtalk_webhook_session_webhooks.json"
        return get_config_path().parent / "dingtalk_webhook_session_webhooks.json"

    def _load_session_webhook_store_from_disk(self) -> None:
        path = self._session_webhook_store_path()
        if not path.is_file():
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                for k, v in data.items():
                    if isinstance(v, str) and v:
                        self._session_webhook_store[k] = {"webhook": v}
                    elif isinstance(v, dict) and v.get("webhook"):
                        self._session_webhook_store[k] = v
        except Exception:
            logger.debug(
                "dingtalk_webhook: load session_webhook store from %s failed",
                path,
                exc_info=True,
            )

    def _save_session_webhook_store_to_disk(self) -> None:
        path = self._session_webhook_store_path()
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(self._session_webhook_store, f, ensure_ascii=False, indent=2)
        except Exception:
            logger.debug(
                "dingtalk_webhook: save session_webhook store to %s failed",
                path,
                exc_info=True,
            )

    async def _save_session_webhook(
        self,
        webhook_key: str,
        webhook_url: str,
        expired_time: Optional[int] = None,
        conversation_id: Optional[str] = None,
        conversation_type: Optional[str] = None,
        sender_staff_id: Optional[str] = None,
    ) -> None:
        if not webhook_key or not webhook_url:
            return
        entry: Dict[str, Any] = {"webhook": webhook_url}
        if expired_time is not None:
            entry["expired_time"] = expired_time
        if conversation_id:
            entry["conversation_id"] = conversation_id
        if conversation_type:
            entry["conversation_type"] = conversation_type
        if sender_staff_id:
            entry["sender_staff_id"] = sender_staff_id
        self._session_webhook_store[webhook_key] = entry
        self._save_session_webhook_store_to_disk()
        logger.debug(
            "dingtalk_webhook: saved session_webhook key=%s", webhook_key
        )

    def _load_session_webhook_entry(
        self, webhook_key: str
    ) -> Optional[Dict[str, Any]]:
        entry = self._session_webhook_store.get(webhook_key)
        if not entry or not entry.get("webhook"):
            return None
        exp = entry.get("expired_time")
        if exp is not None:
            now_ms = int(time.time() * 1000)
            if now_ms > exp - SESSION_WEBHOOK_EXPIRY_SAFETY_MARGIN_MS:
                logger.debug(
                    "dingtalk_webhook: session_webhook expired for key=%s",
                    webhook_key,
                )
                return None
        return entry

    def _get_session_webhook(self, meta: Dict[str, Any]) -> Optional[str]:
        """Extract sessionWebhook from meta (may be in several keys)."""
        return (
            meta.get("session_webhook")
            or meta.get("sessionWebhook")
            or None
        )

    async def _before_consume_process(self, request: "AgentRequest") -> None:
        """Persist sessionWebhook from incoming meta for cron/proactive sends."""
        meta = getattr(request, "channel_meta", None) or {}
        sw = self._get_session_webhook(meta)
        if not sw:
            return
        session_id = getattr(request, "session_id", None)
        if not session_id:
            return
        webhook_key = self.to_handle_from_target(
            user_id=getattr(request, "user_id", None) or "",
            session_id=session_id,
        )
        await self._save_session_webhook(
            webhook_key,
            sw,
            expired_time=meta.get("session_webhook_expired_time"),
            conversation_id=meta.get("conversation_id"),
            conversation_type=meta.get("conversation_type"),
            sender_staff_id=meta.get("sender_staff_id"),
        )

    # ------------------------------------------------------------------
    # Outbound: sessionWebhook signing and sending
    # ------------------------------------------------------------------

    def _hmac_sign(self, timestamp: int) -> str:
        """Compute DingTalk HMAC-SHA256 signature."""
        text = f"{timestamp}\n{self.secret_key}"
        sig = hmac.new(
            self.secret_key.encode("utf-8"),
            text.encode("utf-8"),
            hashlib.sha256,
        ).digest()
        return urllib.parse.quote(base64.b64encode(sig).decode("utf-8"))

    def _signed_webhook_url(self, webhook_url: str) -> str:
        """Append timestamp + sign query params to sessionWebhook URL."""
        timestamp = int(time.time() * 1000)
        sign = self._hmac_sign(timestamp)
        sep = "&" if "?" in webhook_url else "?"
        return f"{webhook_url}{sep}timestamp={timestamp}&sign={sign}"

    async def _send_via_session_webhook(
        self,
        webhook_url: str,
        text: str,
        original_body: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """POST text to sessionWebhook with HMAC signing.

        Returns True on success.
        """
        if not webhook_url:
            return False
        if self._http is None:
            logger.warning("dingtalk_webhook: aiohttp session not ready")
            return False

        signed_url = self._signed_webhook_url(webhook_url) if self.secret_key else webhook_url

        if self.message_type == "text":
            payload = {"msgtype": "text", "text": {"content": text}}
        else:
            norm = dingtalk_markdown.normalize_dingtalk_markdown(text)
            payload = {
                "msgtype": "markdown",
                "markdown": {"title": text[:20] or "Reply", "text": norm},
            }

        # Add @mentions for group chats if we have the sender info
        if original_body and original_body.get("conversationType") == "2":
            at_users = original_body.get("atUsers") or []
            sender_staff_id = str(
                original_body.get("senderStaffId") or original_body.get("sender_staff_id") or ""
            )
            all_ids = list(
                {u.get("dingtalkId") or "" for u in at_users if isinstance(u, dict)}
            )
            if sender_staff_id and sender_staff_id not in all_ids:
                all_ids.append(sender_staff_id)
            all_ids = [i for i in all_ids if i]
            if all_ids:
                payload["at"] = {"atUserIds": all_ids}

        try:
            async with self._http.post(
                signed_url,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                body_bytes = await resp.read()
                body_text = body_bytes.decode("utf-8", errors="replace")
                if resp.status != 200:
                    logger.warning(
                        "dingtalk_webhook sessionWebhook POST failed: "
                        "status=%s body=%s",
                        resp.status,
                        body_text[:200],
                    )
                    return False
                try:
                    result = json.loads(body_text)
                except Exception:
                    result = {}
                errcode = result.get("errcode", 0)
                if errcode != 0:
                    logger.warning(
                        "dingtalk_webhook sessionWebhook API error: "
                        "errcode=%s errmsg=%s",
                        errcode,
                        result.get("errmsg", ""),
                    )
                    return False
                logger.info(
                    "dingtalk_webhook sessionWebhook send OK: msgtype=%s",
                    self.message_type,
                )
                return True
        except Exception:
            logger.exception(
                "dingtalk_webhook sessionWebhook POST exception"
            )
            return False

    async def _send_via_access_token(
        self,
        text: str,
        conversation_id: Optional[str] = None,
        conversation_type: Optional[str] = None,
        sender_staff_id: Optional[str] = None,
    ) -> bool:
        """Proactive send via oapi.dingtalk.com/robot/send (requires access_token).

        Used as fallback when sessionWebhook is unavailable or expired.
        Returns True on success.
        """
        if not self.access_token:
            return False
        if self._http is None:
            return False

        timestamp = int(time.time() * 1000)
        sign = self._hmac_sign(timestamp)
        url = (
            f"https://oapi.dingtalk.com/robot/send"
            f"?access_token={self.access_token}"
            f"&timestamp={timestamp}&sign={sign}"
        )

        if self.message_type == "text":
            payload: Dict[str, Any] = {"msgtype": "text", "text": {"content": text}}
        else:
            norm = dingtalk_markdown.normalize_dingtalk_markdown(text)
            payload = {
                "msgtype": "markdown",
                "markdown": {"title": text[:20] or "Reply", "text": norm},
            }

        try:
            async with self._http.post(
                url,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                body_text = (await resp.read()).decode("utf-8", errors="replace")
                result = {}
                try:
                    result = json.loads(body_text)
                except Exception:
                    pass
                errcode = result.get("errcode", 0)
                if resp.status != 200 or errcode != 0:
                    logger.warning(
                        "dingtalk_webhook access_token send failed: "
                        "status=%s errcode=%s errmsg=%s",
                        resp.status,
                        errcode,
                        result.get("errmsg", ""),
                    )
                    return False
                logger.info("dingtalk_webhook access_token send OK")
                return True
        except Exception:
            logger.exception("dingtalk_webhook access_token send exception")
            return False

    async def _resolve_session_webhook(
        self,
        to_handle: str,
        meta: Optional[Dict[str, Any]],
    ) -> Optional[str]:
        """Resolve the sessionWebhook URL for a given to_handle + meta."""
        # 1. Direct URL in to_handle
        if (to_handle or "").startswith(("http://", "https://")):
            return to_handle

        # 2. Meta carries it directly
        if meta:
            sw = self._get_session_webhook(meta)
            if sw:
                return sw

        # 3. Stored in webhook store by to_handle key
        if to_handle:
            entry = self._load_session_webhook_entry(to_handle)
            if entry and entry.get("webhook"):
                return entry["webhook"]

        return None

    # ------------------------------------------------------------------
    # BaseChannel send interface
    # ------------------------------------------------------------------

    async def send(
        self,
        to_handle: str,
        text: str,
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Send text to DingTalk via sessionWebhook or access_token fallback."""
        meta = meta or {}
        prefix = meta.get("bot_prefix") or self.bot_prefix or ""
        body = prefix + text if prefix and not text.startswith(prefix) else text

        sw = await self._resolve_session_webhook(to_handle, meta)
        if sw:
            ok = await self._send_via_session_webhook(sw, body)
            if ok:
                return
            logger.warning(
                "dingtalk_webhook send: sessionWebhook failed, "
                "trying access_token fallback"
            )

        # Fallback: access_token
        if self.access_token:
            cid = meta.get("conversation_id")
            conv_type = meta.get("conversation_type")
            staff_id = meta.get("sender_staff_id")
            ok = await self._send_via_access_token(body, cid, conv_type, staff_id)
            if ok:
                return

        logger.error(
            "dingtalk_webhook send: all send paths failed for to_handle=%s",
            to_handle,
        )

    async def send_content_parts(
        self,
        to_handle: str,
        parts: List[OutgoingContentPart],
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Format parts into markdown/text and send via sessionWebhook."""
        text_parts: List[str] = []
        meta = meta or {}

        for p in parts:
            t = getattr(p, "type", None)
            if t == ContentType.TEXT and getattr(p, "text", None):
                text_parts.append(p.text or "")
            elif t == ContentType.REFUSAL and getattr(p, "refusal", None):
                text_parts.append(p.refusal or "")
            elif t == ContentType.IMAGE and getattr(p, "image_url", None):
                text_parts.append(f"![image]({p.image_url})")
            elif t == ContentType.VIDEO and getattr(p, "video_url", None):
                text_parts.append(f"[Video: {p.video_url}]")
            elif t == ContentType.AUDIO:
                data = getattr(p, "data", None)
                text_parts.append(f"[Audio: {data or 'audio'}]")
            elif t == ContentType.FILE:
                furl = getattr(p, "file_url", None) or getattr(p, "file_id", None)
                text_parts.append(f"[File: {furl or 'file'}]")

        body = "\n".join(text_parts).strip()
        prefix = meta.get("bot_prefix") or self.bot_prefix or ""
        if prefix and body:
            body = prefix + "  " + body

        if body:
            await self.send(to_handle, body, meta)
