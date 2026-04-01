# -*- coding: utf-8 -*-
"""DingTalk Webhook channel constants."""

# Default path for the inbound HTTP POST callback
WEBHOOK_DEFAULT_PATH = "/api/dingtalk-webhook/message"

# Short suffix length for session_id derived from conversation_id
SESSION_ID_SUFFIX_LEN = 8

# DingTalk msgtype → runtime content type mapping
DINGTALK_TYPE_MAPPING = {
    "picture": "image",
    "voice": "audio",
}

# sessionWebhook expiry safety margin: treat as expired 5 minutes early
SESSION_WEBHOOK_EXPIRY_SAFETY_MARGIN_MS = 5 * 60 * 1000
