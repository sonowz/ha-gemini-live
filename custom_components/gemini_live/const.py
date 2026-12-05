"""Constants for the Gemini Live integration."""

DOMAIN = "gemini_live"

CONF_SERVER_URL = "server_url"
DEFAULT_SERVER_URL = "ws://127.0.0.1:8080/ws/assist"

CONF_DETAILED_LOGGING = "detailed_logging"
DEFAULT_DETAILED_LOGGING = False

CONF_NATIVE_RATE_OUTPUT = "native_rate_output"
DEFAULT_NATIVE_RATE_OUTPUT = True

CONF_RESPONSE_TIMEOUT = "response_timeout"
DEFAULT_RESPONSE_TIMEOUT = 10.0
MIN_RESPONSE_TIMEOUT = 5.0
MAX_RESPONSE_TIMEOUT = 60.0

CONF_SUPPORT_BARGE_IN = "support_barge_in"
DEFAULT_SUPPORT_BARGE_IN = False

GEMINI_TURN_STORE_KEY = "turn_store"
GEMINI_SESSION_MANAGER_KEY = "session_manager"
GEMINI_LIVE_TTS_PLACEHOLDER = "-- gemini live --"

SUPPORTED_LANGUAGES = [
    "en", "en-US", "ko", "ja", "zh", "fr", "de", "es", "it", "pt", "ru",
]


from urllib.parse import urlparse, urlunparse

def get_ws_assist_url(url: str, conversation_id: str | None = None) -> str:
    """Format the WebSocket URL for /ws/assist."""
    cleaned = url.strip()
    if cleaned.startswith("http://"):
        cleaned = "ws://" + cleaned[7:]
    elif cleaned.startswith("https://"):
        cleaned = "wss://" + cleaned[8:]
    elif not cleaned.startswith(("ws://", "wss://")):
        cleaned = "ws://" + cleaned

    parsed = urlparse(cleaned)
    path = parsed.path.rstrip("/")
    if path.endswith("/ws/assist"):
        target_path = path
    elif path.endswith("/assist"):
        target_path = path[:-7] + "/ws/assist"
    elif not path:
        target_path = "/ws/assist"
    else:
        target_path = path + "/ws/assist"

    query = parsed.query
    if conversation_id:
        conv_param = f"conversation_id={conversation_id}"
        query = f"{query}&{conv_param}" if query else conv_param

    return urlunparse((parsed.scheme, parsed.netloc, target_path, parsed.params, query, parsed.fragment))


def get_http_assist_url(url: str) -> str:
    """Format the HTTP URL for /assist."""
    cleaned = url.strip()
    if cleaned.startswith("ws://"):
        cleaned = "http://" + cleaned[5:]
    elif cleaned.startswith("wss://"):
        cleaned = "https://" + cleaned[6:]
    elif not cleaned.startswith(("http://", "https://")):
        cleaned = "http://" + cleaned

    parsed = urlparse(cleaned)
    path = parsed.path.rstrip("/")
    if path.endswith("/ws/assist"):
        target_path = path[:-10] + "/assist"
    elif path.endswith("/assist"):
        target_path = path
    elif not path:
        target_path = "/assist"
    else:
        target_path = path + "/assist"

    return urlunparse((parsed.scheme, parsed.netloc, target_path, parsed.params, parsed.query, parsed.fragment))
