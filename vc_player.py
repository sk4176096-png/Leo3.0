import asyncio
import io
import logging
import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

from pyrogram import Client, filters
import pyrogram.errors as _pyrogram_errors
from pyrogram.errors import FloodWait, InviteHashExpired, UserAlreadyParticipant

for _missing_err in ("GroupcallForbidden", "GroupcallInvalid"):
    if not hasattr(_pyrogram_errors, _missing_err):
        setattr(_pyrogram_errors, _missing_err, type(_missing_err, (Exception,), {}))
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

import config

logger = logging.getLogger("leo_vc_player")

try:
    import yt_dlp
except ImportError:
    yt_dlp = None

try:
    from PIL import Image, ImageDraw, ImageEnhance, ImageFilter, ImageFont
except ImportError:
    Image = None

_PYTGCALLS_VER = 0
PyTgCalls = None
MediaStream = None
AudioQuality = None
AudioPiped = None
GroupCallConfig = None

try:
    from pytgcalls import PyTgCalls as _PyTgCallsV2
    from pytgcalls.types import AudioQuality as _AudioQualityV2
    from pytgcalls.types import MediaStream as _MediaStreamV2

    try:
        from pytgcalls.types import GroupCallConfig as _GroupCallConfigV2
    except Exception:
        _GroupCallConfigV2 = None

    PyTgCalls = _PyTgCallsV2
    MediaStream = _MediaStreamV2
    AudioQuality = _AudioQualityV2
    GroupCallConfig = _GroupCallConfigV2
    _PYTGCALLS_VER = 2
except ImportError:
    try:
        from pytgcalls import PyTgCalls as _PyTgCallsV1
        from pytgcalls.types.input_stream import AudioPiped as _AudioPipedV1

        PyTgCalls = _PyTgCallsV1
        AudioPiped = _AudioPipedV1
        _PYTGCALLS_VER = 1
    except ImportError:
        PyTgCalls = None
        _PYTGCALLS_VER = 0


# Apply compat shim immediately before importing pytgcalls


assistant: Optional[Client] = None
call_py: Optional[Any] = None
_GroupCallConfig = _GroupCallConfigV2 if '_GroupCallConfigV2' in globals() else None
_bot_client: Optional[Client] = None
ASSISTANT_READY: bool = False
ASSISTANT_ERROR: str = ""
ASSISTANT_INFO: str = "Not initialized"

VC_QUEUES: Dict[int, List[Dict[str, str]]] = {}
VC_ACTIVE: Dict[int, bool] = {}
VC_PAUSED: Dict[int, bool] = {}
VC_AUTOPLAY: Dict[int, bool] = {}
_RESOLVED_PEERS: set = set()
_PEER_LOCK = asyncio.Lock()


def _resolve_raw_cookie_url(url: str) -> str:
    url = (url or "").strip()
    low = url.lower()
    parts = [p for p in (url.split("?")[0].rstrip("/").split("/")) if p]
    paste_id = parts[-1] if parts else ""
    if "pastebin.com/" in low and "/raw/" not in low and paste_id:
        return f"https://pastebin.com/raw/{paste_id}"
    if "batbin.me/" in low and "/raw/" not in low and paste_id:
        return f"https://batbin.me/raw/{paste_id}"
    return url


def _fetch_cookies_from_url_sync(cookie_path: str) -> bool:
    cookie_url = (
        os.getenv("COOKIE_URL", "").strip()
        or str(getattr(config, "COOKIE_URL", "") or "").strip()
    )
    if not cookie_url:
        return False
    try:
        import requests
    except ImportError:
        return False

    raw_url = _resolve_raw_cookie_url(cookie_url)
    try:
        resp = requests.get(
            raw_url,
            timeout=10,
            headers={"User-Agent": "Mozilla/5.0 (compatible; LeoCookieFetcher/1.0)"},
        )
        resp.raise_for_status()
        content = (resp.text or "").strip()
        if "# Netscape" not in content and len(content) < 80:
            return False
        with open(cookie_path, "w", encoding="utf-8", newline="\n") as f:
            f.write(content + "\n")
        return True
    except Exception:
        return False


def _prepare_cookies_file() -> Optional[str]:
    cookie_path = str(getattr(config, "COOKIE_PATH", "") or "cookies.txt").strip() or "cookies.txt"
    env_cookies = os.getenv("YT_COOKIES", "").strip()
    if env_cookies:
        if "\\n" in env_cookies and "\n" not in env_cookies:
            env_cookies = env_cookies.replace("\\n", "\n")
        if env_cookies.startswith('"') and env_cookies.endswith('"'):
            env_cookies = env_cookies[1:-1]
        try:
            with open(cookie_path, "w", encoding="utf-8", newline="\n") as f:
                f.write(env_cookies.strip() + "\n")
        except Exception:
            pass

    if not (os.path.exists(cookie_path) and os.path.getsize(cookie_path) > 20):
        _fetch_cookies_from_url_sync(cookie_path)

    return cookie_path if os.path.exists(cookie_path) and os.path.getsize(cookie_path) > 20 else None


def get_cookies_status() -> str:
    path = _prepare_cookies_file()
    if path:
        return f"Found ({path})"
    if os.getenv("COOKIE_URL", "").strip() or getattr(config, "COOKIE_URL", ""):
        return "Configured via COOKIE_URL (not cached yet)"
    return "Not found (yt-dlp fallback active)"


def _get_music_api_config() -> Tuple[str, str, str]:
    api_key = (
        os.getenv("MUSIC_API_KEY", "").strip()
        or os.getenv("API_KEY", "").strip()
        or os.getenv("VISHAL_API_KEY", "").strip()
        or os.getenv("ARTIST_API_KEY", "").strip()
        or str(getattr(config, "MUSIC_API_KEY", "") or "").strip()
        or str(getattr(config, "API_KEY", "") or "").strip()
    )
    primary_url = (
        os.getenv("MUSIC_API_URL", "").strip()
        or os.getenv("PRIMARY_API_URL", "").strip()
        or os.getenv("API_URL", "").strip()
        or str(getattr(config, "MUSIC_API_URL", "") or "").strip()
        or str(getattr(config, "PRIMARY_API_URL", "") or "").strip()
    ).rstrip("/")
    fallback_url = (
        os.getenv("FALLBACK_API_URL", "").strip()
        or str(getattr(config, "FALLBACK_API_URL", "") or "").strip()
    ).rstrip("/")
    return api_key, primary_url, fallback_url


def get_music_api_status() -> str:
    api_key, primary_url, _ = _get_music_api_config()
    if not api_key and not primary_url:
        return "Not Set (yt-dlp + cookies)"
    masked = f"{api_key[:4]}***{api_key[-3:]}" if len(api_key) > 7 else ("Set" if api_key else "No Key")
    return f"Configured ({masked} @ {primary_url or 'Default'})"


def _parse_api_stream_payload(data: Any, fallback_query: str) -> Optional[Dict[str, str]]:
    if isinstance(data, list) and data:
        data = data[0]
    if not isinstance(data, dict):
        return None
    for container_key in ("data", "result", "stream", "track", "info"):
        nested = data.get(container_key)
        if isinstance(nested, dict):
            data = {**data, **nested}
            break

    stream_url = ""
    for k in ("stream_url", "download_url", "audio_url", "url", "link", "direct_url"):
        val = data.get(k)
        if isinstance(val, str) and val.startswith(("http://", "https://")):
            stream_url = val.strip()
            break
    if not stream_url:
        return None

    title = data.get("title") or data.get("name") or data.get("song_name") or fallback_query
    dur_raw = data.get("duration") or data.get("length") or 0
    if isinstance(dur_raw, str) and ":" in dur_raw:
        dur_str = dur_raw
    else:
        try:
            dur_sec = int(float(dur_raw or 0))
        except Exception:
            dur_sec = 0
        mins, secs = divmod(dur_sec, 60)
        dur_str = f"{mins}:{secs:02d}" if dur_sec > 0 else "Live"

    thumb_url = data.get("thumbnail") or data.get("thumb") or data.get("cover") or ""
    webpage_url = data.get("webpage_url") or data.get("yt_url") or data.get("watch_url") or stream_url
    return {
        "title": str(title),
        "url": stream_url,
        "webpage_url": str(webpage_url),
        "thumbnail": str(thumb_url),
        "duration": dur_str,
    }


def _extract_music_api_stream_sync(query: str) -> Optional[Dict[str, str]]:
    api_key, primary_url, fallback_url = _get_music_api_config()
    if not api_key and not primary_url:
        return None
    try:
        import requests
    except ImportError:
        return None

    bases = [u for u in (primary_url, fallback_url) if u]
    if not bases:
        return None

    q_clean = query.strip()
    is_url = bool(re.match(r"^https?://", q_clean, flags=re.IGNORECASE))

    for base in bases:
        if is_url:
            candidates = [
                (f"{base}/download", {"url": q_clean, "type": "audio", "api_key": api_key, "key": api_key}),
                (f"{base}/stream", {"url": q_clean, "type": "audio", "api_key": api_key, "key": api_key}),
                (f"{base}/song", {"url": q_clean, "api_key": api_key, "key": api_key}),
            ]
        else:
            candidates = [
                (f"{base}/search", {"q": q_clean, "query": q_clean, "api_key": api_key, "key": api_key}),
                (f"{base}/play", {"query": q_clean, "q": q_clean, "api_key": api_key, "key": api_key}),
                (f"{base}/song", {"query": q_clean, "q": q_clean, "api_key": api_key, "key": api_key}),
                (f"{base}/download", {"query": q_clean, "type": "audio", "api_key": api_key, "key": api_key}),
            ]

        headers = {"User-Agent": "Mozilla/5.0 (compatible; LeoMusicClient/1.0)"}
        if api_key:
            headers["x-api-key"] = api_key
            headers["Authorization"] = f"Bearer {api_key}"

        for endpoint, params in candidates:
            clean_params = {k: v for k, v in params.items() if v}
            try:
                resp = requests.get(endpoint, params=clean_params, headers=headers, timeout=10)
                if resp.status_code != 200:
                    continue
                ctype = (resp.headers.get("Content-Type") or "").lower()
                if "application/json" in ctype or resp.text.lstrip().startswith(("{", "[")):
                    parsed = _parse_api_stream_payload(resp.json(), q_clean)
                    if parsed:
                        return parsed
            except Exception:
                continue
    return None


def _pick_best_media_url(info: Dict[str, Any]) -> Optional[str]:
    direct = info.get("url")
    if isinstance(direct, str) and direct.startswith(("http://", "https://")):
        return direct
    formats = info.get("formats") or []
    if isinstance(formats, list) and formats:
        audio_fmts = [
            f for f in formats
            if isinstance(f, dict)
            and f.get("url")
            and str(f.get("url")).startswith(("http://", "https://"))
            and f.get("acodec") not in (None, "none")
        ]
        if audio_fmts:
            audio_fmts.sort(key=lambda x: (x.get("abr") or x.get("tbr") or 0))
            return audio_fmts[-1]["url"]
        any_fmts = [
            f for f in formats
            if isinstance(f, dict)
            and f.get("url")
            and str(f.get("url")).startswith(("http://", "https://"))
        ]
        if any_fmts:
            any_fmts.sort(key=lambda x: (x.get("tbr") or 0))
            return any_fmts[-1]["url"]
    return None


def _resolve_search_target(query: str, cookie_file: Optional[str]) -> Tuple[str, str, int]:
    q = query.strip()
    if re.match(r"^https?://", q, flags=re.IGNORECASE):
        return q, q, 0

    search_opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "extract_flat": True,
        "noplaylist": True,
        "socket_timeout": 8,
        "retries": 1,
    }
    if cookie_file:
        search_opts["cookiefile"] = cookie_file

    try:
        with yt_dlp.YoutubeDL(search_opts) as ydl:
            res = ydl.extract_info(f"ytsearch1:{q}", download=False)
            entries = (res or {}).get("entries") if isinstance(res, dict) else None
            if entries and isinstance(entries, list) and isinstance(entries[0], dict):
                first = entries[0]
                vid = first.get("id") or ""
                url = first.get("url") or first.get("webpage_url") or ""
                if not str(url).startswith("http") and vid:
                    url = f"https://www.youtube.com/watch?v={vid}"
                if str(url).startswith("http"):
                    return (
                        str(url),
                        str(first.get("title") or q),
                        int(first.get("duration") or 0),
                    )
    except Exception:
        pass

    return f"ytsearch1:{q}", q, 0


def _extract_yt_stream_sync(query: str) -> Dict[str, str]:
    if yt_dlp is None:
        raise RuntimeError("yt-dlp installed nahi hai.")
    cookie_file = _prepare_cookies_file()
    q_clean = query.strip()
    is_url = bool(re.match(r"^https?://", q_clean, flags=re.IGNORECASE))
    target_url = q_clean if is_url else f"ytsearch1:{q_clean}"

    base_opts: Dict[str, Any] = {
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "source_address": "0.0.0.0",
        "ignore_no_formats_error": True,
        "socket_timeout": 5,
        "retries": 0,
        "fragment_retries": 0,
    }

    attempts: List[Dict[str, Any]] = []
    client_sets: List[Optional[List[str]]] = [
        ["web_safari", "web"],
        ["ios", "mweb"],
        ["android", "web"],
        None,
    ]
    for clients in client_sets:
        if cookie_file:
            opt_ck: Dict[str, Any] = {**base_opts, "cookiefile": cookie_file, "format": "bestaudio*/best/bestaudio/worst"}
            if clients:
                opt_ck["extractor_args"] = {"youtube": {"player_client": clients}}
            attempts.append(opt_ck)
        opt_nock: Dict[str, Any] = {**base_opts, "format": "bestaudio*/best/bestaudio/worst"}
        if clients:
            opt_nock["extractor_args"] = {"youtube": {"player_client": clients}}
        attempts.append(opt_nock)

    last_err: Optional[Exception] = None
    for opts in attempts:
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(target_url, download=False)
                if isinstance(info, dict) and info.get("entries"):
                    entries = [e for e in info["entries"] if isinstance(e, dict)]
                    info = entries[0] if entries else None
                if not isinstance(info, dict):
                    continue
                stream_url = _pick_best_media_url(info)
                if not stream_url:
                    last_err = RuntimeError("Playable stream URL nahi mila.")
                    continue
                dur_sec = int(info.get("duration") or 0)
                mins, secs = divmod(dur_sec, 60)
                thumb = info.get("thumbnail") or ""
                if not thumb and isinstance(info.get("thumbnails"), list) and info["thumbnails"]:
                    thumb = info["thumbnails"][-1].get("url") or ""
                return {
                    "title": info.get("title") or q_clean,
                    "url": stream_url,
                    "webpage_url": info.get("webpage_url") or target_url,
                    "thumbnail": str(thumb),
                    "duration": f"{mins}:{secs:02d}" if dur_sec else "Live",
                }
        except Exception as e:
            last_err = e
            continue

    # Fast fallback: SoundCloud search when YouTube blocks direct stream URLs on datacenter/Railway IPs
    if not is_url:
        sc_opts: Dict[str, Any] = {
            **base_opts,
            "format": "bestaudio/best",
        }
        try:
            with yt_dlp.YoutubeDL(sc_opts) as ydl:
                info = ydl.extract_info(f"scsearch1:{q_clean}", download=False)
                if isinstance(info, dict) and info.get("entries"):
                    entries = [e for e in info["entries"] if isinstance(e, dict)]
                    info = entries[0] if entries else None
                if isinstance(info, dict):
                    stream_url = _pick_best_media_url(info)
                    if stream_url:
                        dur_sec = int(info.get("duration") or 0)
                        mins, secs = divmod(dur_sec, 60)
                        thumb = info.get("thumbnail") or ""
                        return {
                            "title": info.get("title") or q_clean,
                            "url": stream_url,
                            "webpage_url": info.get("webpage_url") or stream_url,
                            "thumbnail": str(thumb),
                            "duration": f"{mins}:{secs:02d}" if dur_sec else "Live",
                        }
        except Exception as e:
            last_err = e

    raise RuntimeError(str(last_err) if last_err else "Playable stream URL nahi mila.")


def _extract_media_stream_sync(query: str) -> Dict[str, str]:
    api_track = _extract_music_api_stream_sync(query)
    if api_track is not None:
        return api_track
    return _extract_yt_stream_sync(query)


def _generate_digital_card_sync(track: Dict[str, str]) -> Optional[bytes]:
    """Generates a 1280x720 digital music card image matching the sleek Now-Playing card style."""
    if Image is None:
        return None
    try:
        import requests
    except ImportError:
        return None

    thumb_url = (track.get("thumbnail") or "").strip()
    if not thumb_url.startswith(("http://", "https://")):
        return None

    try:
        resp = requests.get(
            thumb_url,
            timeout=6,
            headers={"User-Agent": "Mozilla/5.0 (compatible; LeoCardBuilder/1.0)"},
        )
        resp.raise_for_status()
        cover = Image.open(io.BytesIO(resp.content)).convert("RGB")
    except Exception:
        return None

    try:
        w, h = 1280, 720
        ratio = max(w / max(cover.width, 1), h / max(cover.height, 1))
        bg = cover.resize((int(cover.width * ratio), int(cover.height * ratio)), Image.LANCZOS)
        left, top = (bg.width - w) // 2, (bg.height - h) // 2
        bg = bg.crop((left, top, left + w, top + h))
        bg = bg.filter(ImageFilter.GaussianBlur(26))
        bg = ImageEnhance.Brightness(bg).enhance(0.55)
        bg = ImageEnhance.Color(bg).enhance(1.25).convert("RGBA")

        # Subtle dark glass panel in center
        overlay = Image.new("RGBA", (w, h), (0, 0, 0, 0))
        draw_ov = ImageDraw.Draw(overlay, "RGBA")
        draw_ov.rounded_rectangle(
            (130, 52, w - 130, h - 52),
            radius=36,
            fill=(15, 20, 28, 155),
            outline=(255, 255, 255, 45),
            width=2,
        )
        bg.alpha_composite(overlay)

        # Rounded album cover
        max_cw, max_ch = 640, 350
        sc = min(max_cw / max(cover.width, 1), max_ch / max(cover.height, 1))
        cw, ch = max(120, int(cover.width * sc)), max(90, int(cover.height * sc))
        cx, cy = (w - cw) // 2, 86 + (max_ch - ch) // 2

        mask = Image.new("L", (cw, ch), 0)
        ImageDraw.Draw(mask).rounded_rectangle((0, 0, cw - 1, ch - 1), radius=28, fill=255)
        art = cover.resize((cw, ch), Image.LANCZOS).convert("RGBA")
        bg.paste(art, (cx, cy), mask)

        draw = ImageDraw.Draw(bg, "RGBA")
        font_title = ImageFont.load_default()
        font_sub = ImageFont.load_default()
        for fp in (
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
        ):
            if os.path.exists(fp):
                try:
                    font_title = ImageFont.truetype(fp, 34)
                    font_sub = ImageFont.truetype(fp, 24)
                    break
                except Exception:
                    pass

        title_txt = re.sub(r"\s+", " ", (track.get("title") or "Now Streaming").strip())
        if len(title_txt) > 48:
            title_txt = title_txt[:47].rstrip() + "…"
        dur_txt = f"00:00  ●━━━━━━━━━━━━━━  {track.get('duration') or '0:00'}"

        draw.text((w // 2, 485), title_txt, font=font_title, fill=(255, 255, 255, 255), anchor="mm")
        draw.text((w // 2, 540), dur_txt, font=font_sub, fill=(220, 230, 245, 235), anchor="mm")

        # Sleek media buttons graphic bar at bottom
        bar_y = 602
        draw.rounded_rectangle((w // 2 - 220, bar_y - 22, w // 2 + 220, bar_y + 22), radius=22, fill=(255, 255, 255, 28))
        draw.text((w // 2 - 120, bar_y), "II", font=font_sub, fill=(255, 255, 255, 245), anchor="mm")
        draw.text((w // 2, bar_y), "STREAMING", font=font_sub, fill=(130, 215, 255, 255), anchor="mm")
        draw.text((w // 2 + 125, bar_y), "|►►", font=font_sub, fill=(255, 255, 255, 245), anchor="mm")

        out = io.BytesIO()
        bg.convert("RGB").save(out, format="JPEG", quality=90)
        return out.getvalue()
    except Exception:
        return None


def _build_digital_caption(track: Dict[str, str], requester_name: str, queued_pos: Optional[int] = None) -> str:
    title = (track.get("title") or "Unknown Track").replace("<", "&lt;").replace(">", "&gt;")
    req = (requester_name or "Listener").replace("<", "&lt;").replace(">", "&gt;")
    dur = track.get("duration") or "--:--"
    if queued_pos is not None:
        return (
            f"<blockquote>▣ Queued #{queued_pos} ❞</blockquote>\n"
            f"<blockquote>▣ Title : {title} ❞\n"
            f"▣ Duration : {dur}  |  By : {req}</blockquote>"
        )
    return (
        f"<blockquote>▣ Streaming ❞</blockquote>\n"
        f"<blockquote>▣ Title : {title} ❞\n"
        f"▣ Requested By : {req}</blockquote>"
    )


def vc_controls_keyboard(chat_id: int, track: Dict[str, str], paused: bool = False) -> InlineKeyboardMarkup:
    dur = track.get("duration") or "0:00"
    autoplay_on = bool(VC_AUTOPLAY.get(chat_id, False))
    ap_label = "🔁 AUTOPLAY: ON ✅" if autoplay_on else "🔁 TAP TO ON AUTOPLAY: ❌"
    pr_btn = InlineKeyboardButton("▷", callback_data="vc_resume") if paused else InlineKeyboardButton("II", callback_data="vc_pause")

    rows = [
        [InlineKeyboardButton(f"00:05 ⚪────────── {dur}", callback_data="vc_status")],
        [InlineKeyboardButton(ap_label, callback_data="vc_autoplay")],
        [
            pr_btn,
            InlineKeyboardButton("ADD IT", callback_data="vc_addit"),
            InlineKeyboardButton("|►►", callback_data="vc_skip"),
        ],
        [InlineKeyboardButton("⏹ STOP", callback_data="vc_stop")],
    ]
    return InlineKeyboardMarkup(rows)


async def start_assistant(bot_app: Client) -> bool:
    global assistant, call_py, _bot_client, ASSISTANT_READY, ASSISTANT_ERROR, ASSISTANT_INFO

    _bot_client = bot_app

    if PyTgCalls is None or _PYTGCALLS_VER == 0:
        ASSISTANT_READY = False
        ASSISTANT_ERROR = "py-tgcalls installed nahi hai (pip install py-tgcalls)."
        ASSISTANT_INFO = "py-tgcalls not installed"
        return False

    raw_session = (
        os.getenv("STRING_SESSION", "")
        or os.getenv("ASSISTANT_SESSION", "")
        or str(getattr(config, "STRING_SESSION", "") or "")
    )
    string_session = re.sub(r"\s+", "", raw_session).strip('"').strip("'")
    if not string_session:
        ASSISTANT_READY = False
        ASSISTANT_ERROR = "STRING_SESSION env variable set nahi hai."
        ASSISTANT_INFO = "STRING_SESSION not set"
        return False

    api_id = getattr(config, "API_ID", None) or os.getenv("API_ID")
    api_hash = getattr(config, "API_HASH", None) or os.getenv("API_HASH")
    if not api_id or not api_hash:
        ASSISTANT_READY = False
        ASSISTANT_ERROR = "API_ID ya API_HASH missing hai."
        ASSISTANT_INFO = "API_ID / API_HASH missing"
        return False

    _prepare_cookies_file()

    try:
        assistant = Client(
            name="KeoVCAssistant",
            api_id=int(api_id),
            api_hash=str(api_hash),
            session_string=string_session,
            in_memory=True,
        )
        call_py = PyTgCalls(assistant)

        if _PYTGCALLS_VER == 2:
            @call_py.on_update()
            async def _on_stream_update(_, update):
                cls_name = type(update).__name__
                if "StreamAudioEnded" in cls_name or "StreamEnded" in cls_name:
                    cid = getattr(update, "chat_id", None)
                    if cid:
                        await _play_next_in_queue(cid)
        elif _PYTGCALLS_VER == 1:
            try:
                @call_py.on_stream_end()
                async def _on_stream_end_v1(_, update):
                    cid = getattr(update, "chat_id", None)
                    if cid:
                        await _play_next_in_queue(cid)
            except Exception:
                pass

        await assistant.start()
        try:
            async for _ in assistant.get_dialogs(limit=100):
                pass
        except Exception:
            pass
        await call_py.start()
        me = await assistant.get_me()
        ASSISTANT_READY = True
        ASSISTANT_ERROR = ""
        ASSISTANT_INFO = f"Active ({me.first_name} | ID: {me.id})"
        logger.info(f"VC Assistant started successfully: {ASSISTANT_INFO}")
        return True
    except Exception as e:
        ASSISTANT_READY = False
        ASSISTANT_ERROR = str(e)
        ASSISTANT_INFO = f"Error: {e}"
        logger.error(f"Failed to start VC Assistant: {e}")
        return False


init_vc_assistant = start_assistant


def detect_vc_command(text: str, allow_without_vc: bool = False) -> Optional[Tuple[str, str]]:
    if not text:
        return None
    raw = text.strip()
    if len(raw) > 160:
        return None
    low = raw.lower()
    has_vc_word = bool(re.search(r"\b(vc|voice\s*chat|voicechat|call)\b", low))
    has_music_noun = bool(re.search(r"\b(song|songs|gaana|gana|music|track|dj)\b", low))
    if not has_vc_word and not allow_without_vc:
        bot_addressed = bool(re.search(r"^\s*(hey\s+|oye\s+|arre\s+)?keo\b", low))
        if not (bot_addressed and has_music_noun):
            return None

    if re.search(r"\b(stop|band|ruk|end|leave|nikal)\b", low) and (has_vc_word or has_music_noun):
        return ("stop", "")
    if re.search(r"\b(skip|next|agla|badlo|change)\b", low) and (has_vc_word or has_music_noun):
        return ("skip", "")
    if re.search(r"\b(pause|roko|rukja)\b", low) and (has_vc_word or has_music_noun):
        return ("pause", "")
    if re.search(r"\b(resume|unpause|wapas\s*chalao|continue)\b", low) and (has_vc_word or has_music_noun):
        return ("resume", "")

    has_play_word = bool(re.search(r"\b(play|bajao|baja|chalao|chala|sunao|suna|lagao|laga)\b", low))
    if not has_play_word:
        return None
    if not has_vc_word and not (has_music_noun or re.search(r"\b(play|bajao|chalao|lagao)\b", low)):
        return None

    cleaned = re.sub(r"@[A-Za-z0-9_]+", " ", raw)
    cleaned = re.sub(r"^\s*(hey\s+|oye\s+|arre\s+|ji\s+)?keo\b[,:\s-]*", " ", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(
        r"\b(on\s+the\s+vc|in\s+the\s+vc|on\s+vc|in\s+vc|vc\s+par|vc\s+per|vc\s+pe|vc\s+mein|vc\s+me|voice\s*chat\s*(par|per|pe|mein|me)?|vc)\b",
        " ",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(
        r"\b(please|pls|plz|zara|ek|koi|achha|accha|badhiya|mast|new|naya|sa|si|yeh|ye|wo|woh|wala|wali|"
        r"song|songs|gaana|gana|music|audio|track|dj|"
        r"play|kar\s*do|kardo|kar\s*de|karde|karna|karo|kariye|bajao|baja\s*do|bajado|baja\s*de|"
        r"chalao|chala\s*do|chalado|sunao|suna\s*do|lagao|laga\s*do)\b",
        " ",
        cleaned,
        flags=re.IGNORECASE,
    )
    song_query = re.sub(r"\s{2,}", " ", cleaned).strip(" ,.!?-")
    return ("play", song_query) if len(song_query) >= 2 else None


async def _can_assistant_resolve(chat_id: int) -> bool:
    if chat_id in _RESOLVED_PEERS:
        return True
    if assistant is None:
        return False
    try:
        if hasattr(assistant, "resolve_peer"):
            await asyncio.wait_for(assistant.resolve_peer(chat_id), timeout=2.0)
        else:
            await asyncio.wait_for(assistant.get_chat(chat_id), timeout=2.0)
        _RESOLVED_PEERS.add(chat_id)
        return True
    except Exception:
        return False


async def _warm_peer_cache_fast(chat_id: int) -> None:
    if chat_id in _RESOLVED_PEERS or assistant is None:
        return
    async with _PEER_LOCK:
        if chat_id in _RESOLVED_PEERS:
            return

        if await _can_assistant_resolve(chat_id):
            return

        # Ask bot client for chat username/invite link so assistant can resolve/join cleanly
        bot_chat_uname = ""
        bot_invite_link = ""
        if _bot_client is not None:
            try:
                bchat = await asyncio.wait_for(_bot_client.get_chat(chat_id), timeout=2.0)
                bot_chat_uname = getattr(bchat, "username", "") or ""
                bot_invite_link = getattr(bchat, "invite_link", "") or ""
            except Exception:
                pass

        if bot_chat_uname:
            try:
                await asyncio.wait_for(assistant.get_chat(bot_chat_uname), timeout=2.0)
            except Exception:
                pass
            if await _can_assistant_resolve(chat_id):
                return

        try:
            count = 0
            async for dialog in assistant.get_dialogs(limit=100):
                count += 1
                if dialog.chat and dialog.chat.id == chat_id:
                    break
                if count >= 100:
                    break
        except Exception:
            pass
        if await _can_assistant_resolve(chat_id):
            return

        if _bot_client is not None:
            try:
                invite_link = bot_invite_link or await asyncio.wait_for(
                    _bot_client.export_chat_invite_link(chat_id), timeout=2.5
                )
                if invite_link:
                    try:
                        await asyncio.wait_for(assistant.get_chat(invite_link), timeout=2.5)
                    except Exception:
                        pass
                    if not await _can_assistant_resolve(chat_id):
                        try:
                            await asyncio.wait_for(assistant.join_chat(invite_link), timeout=3.5)
                        except UserAlreadyParticipant:
                            pass
                        except Exception:
                            pass
            except Exception:
                pass

        await _can_assistant_resolve(chat_id)


_warm_peer_cache = _warm_peer_cache_fast


async def _ensure_assistant_in_group_fast(chat_id: int) -> Tuple[bool, str]:
    """Ensure assistant is in the group and peer ID is resolved (ArtistMusic-style pre-check)."""
    if not assistant or not _bot_client:
        return False, "Assistant ID initialize nahi hui hai."

    try:
        await _warm_peer_cache_fast(chat_id)
    except Exception:
        pass

    if await _can_assistant_resolve(chat_id):
        return True, ""

    try:
        me = await asyncio.wait_for(assistant.get_me(), timeout=3.0)
        member = await asyncio.wait_for(_bot_client.get_chat_member(chat_id, me.id), timeout=3.0)
        status_str = str(getattr(member, "status", "")).upper()
        if any(tag in status_str for tag in ("BANNED", "KICKED", "LEFT")):
            invite_link = await asyncio.wait_for(
                _bot_client.export_chat_invite_link(chat_id), timeout=3.0
            )
            try:
                await asyncio.wait_for(assistant.join_chat(invite_link), timeout=5.0)
            except UserAlreadyParticipant:
                pass
    except UserAlreadyParticipant:
        pass
    except FloodWait as fw:
        return False, f"Assistant par Telegram FloodWait hai ({fw.value}s baad try karein)."
    except InviteHashExpired:
        return False, "Group invite link expired hai, Assistant ko manually group mein add karein."
    except Exception:
        pass

    try:
        await _warm_peer_cache_fast(chat_id)
    except Exception:
        pass

    if await _can_assistant_resolve(chat_id):
        return True, ""

    return False, (
        f"Assistant ID is group (`{chat_id}`) ka peer resolve nahi kar pa rahi hai. "
        "Assistant ID ko group mein add karein ya group se 1 message bhej kar dobara `/play` karein."
    )


async def _reset_stale_call_if_needed(chat_id: int) -> None:
    """Leave any stale/existing call session before starting fresh playback (like ArtistMusic calls.py)."""
    if not call_py:
        return
    try:
        if hasattr(call_py, "get_call"):
            existing = await asyncio.wait_for(call_py.get_call(chat_id), timeout=3.0)
            if existing:
                if hasattr(call_py, "leave_call"):
                    await asyncio.wait_for(call_py.leave_call(chat_id, close=False), timeout=5.0)
                elif hasattr(call_py, "leave_group_call"):
                    await asyncio.wait_for(call_py.leave_group_call(chat_id), timeout=5.0)
                await asyncio.sleep(0.5)
    except Exception:
        pass


async def _play_once(
    chat_id: int,
    stream_url: str,
    timeout_sec: float = 45.0
) -> None:

    if call_py is None:
        raise RuntimeError("PyTgCalls active nahi hai.")

    if _PYTGCALLS_VER == 2:
        stream = MediaStream(
            stream_url,
            audio_parameters=AudioQuality.HIGH,
        )

        await asyncio.wait_for(
            call_py.play(chat_id, stream),
            timeout=timeout_sec
        )

    elif _PYTGCALLS_VER == 1:
        stream = AudioPiped(stream_url)

        await asyncio.wait_for(
            call_py.join_group_call(chat_id, stream),
            timeout=timeout_sec
        )

    else:
        raise RuntimeError(
            "Supported PyTgCalls version installed nahi hai."
        )


async def _start_stream(chat_id: int, track: Dict[str, str]) -> None:
    if not call_py:
        raise RuntimeError("PyTgCalls active nahi hai.")
    ok, err_msg = await _ensure_assistant_in_group_fast(chat_id)
    if not ok:
        raise RuntimeError(f"Peer id invalid: {err_msg}")
    await _reset_stale_call_if_needed(chat_id)
    stream_url = track["url"]
    try:
        await _play_once(chat_id, stream_url, timeout_sec=35.0)
    except Exception as e:
        err_low = str(e).lower()
        if isinstance(e, asyncio.TimeoutError) or "peer id invalid" in err_low or "timed out" in err_low or "connection" in err_low:
            logger.warning(f"VC play initial attempt timed out/retried for {chat_id} [{type(e).__name__}]: {repr(e)}")
            _RESOLVED_PEERS.discard(chat_id)
            try:
                if hasattr(call_py, "leave_call"):
                    await asyncio.wait_for(call_py.leave_call(chat_id, close=False), timeout=5.0)
                elif hasattr(call_py, "leave_group_call"):
                    await asyncio.wait_for(call_py.leave_group_call(chat_id), timeout=5.0)
            except Exception:
                pass
            await _ensure_assistant_in_group_fast(chat_id)
            await asyncio.sleep(1.0)
            await _play_once(chat_id, stream_url, timeout_sec=45.0)
        else:
            raise
    VC_ACTIVE[chat_id] = True
    VC_PAUSED[chat_id] = False
    _RESOLVED_PEERS.add(chat_id)


async def _play_next_in_queue(chat_id: int) -> Optional[Dict[str, str]]:
    q = VC_QUEUES.get(chat_id) or []
    if len(q) > 1:
        q.pop(0)
        next_track = q[0]
        await _start_stream(chat_id, next_track)
        return next_track

    if VC_AUTOPLAY.get(chat_id):
        current_title = q[0].get("title", "") if q else ""
        query = f"{current_title} mix" if current_title else "trending hindi songs"
        try:
            loop = asyncio.get_running_loop()
            auto_track = await asyncio.wait_for(
                loop.run_in_executor(None, _extract_media_stream_sync, query),
                timeout=18.0,
            )
            auto_track["requester"] = "Autoplay"
            q.clear()
            q.append(auto_track)
            await _start_stream(chat_id, auto_track)
            return auto_track
        except Exception:
            pass

    VC_QUEUES.pop(chat_id, None)
    VC_ACTIVE[chat_id] = False
    VC_PAUSED[chat_id] = False
    if call_py:
        try:
            if _PYTGCALLS_VER == 2:
                await asyncio.wait_for(call_py.leave_call(chat_id), timeout=8.0)
            else:
                await asyncio.wait_for(call_py.leave_group_call(chat_id), timeout=8.0)
        except Exception:
            pass
    return None


async def _send_now_playing_card(
    message: Message,
    status_msg: Message,
    chat_id: int,
    track: Dict[str, str],
    requester_name: str,
) -> None:
    caption = _build_digital_caption(track, requester_name)
    kb = vc_controls_keyboard(chat_id, track, paused=False)
    loop = asyncio.get_running_loop()
    card_bytes = await loop.run_in_executor(None, _generate_digital_card_sync, track)

    if card_bytes:
        try:
            bio = io.BytesIO(card_bytes)
            bio.name = "now_playing.jpg"
            await message.reply_photo(photo=bio, caption=caption, reply_markup=kb)
            try:
                await status_msg.delete()
            except Exception:
                pass
            return
        except Exception:
            pass

    try:
        await status_msg.edit_text(caption, reply_markup=kb)
    except Exception:
        await message.reply_text(caption, reply_markup=kb)


async def _auto_delete_after(msg: Optional[Message], delay: float = 8.0) -> None:
    if msg is None:
        return
    try:
        await asyncio.sleep(delay)
        await msg.delete()
    except Exception:
        pass


async def handle_vc_play(message: Message, query: str, requester_name: str) -> None:
    chat_id = message.chat.id
    if not ASSISTANT_READY or not call_py:
        warn_msg = await message.reply_text(
            "⚠️ **VC Assistant ID abhi connected nahi hai!**\n"
            "Railway Variables mein `STRING_SESSION` add karein taaki Assistant ID VC join karke gaana play kar sake."
        )
        asyncio.create_task(_auto_delete_after(warn_msg, 8.0))
        return

    status_msg = await message.reply_text(f"🔎 **Searching:** `{query}`...")

    # Run peer check and stream extraction in parallel so VC join is super fast
    peer_task = asyncio.create_task(_ensure_assistant_in_group_fast(chat_id))
    loop = asyncio.get_running_loop()
    stream_task = asyncio.create_task(
        asyncio.wait_for(loop.run_in_executor(None, _extract_media_stream_sync, query), timeout=20.0)
    )

    try:
        ok, err_msg = await peer_task
        if not ok:
            stream_task.cancel()
            await status_msg.edit_text(f"❌ {err_msg}")
            return

        track = await stream_task
        track["requester"] = requester_name
    except asyncio.TimeoutError:
        await status_msg.edit_text(
            "❌ **Stream fetch timeout ho gaya.** Cookies (`COOKIE_URL` / `YT_COOKIES`) ya song query check karein."
        )
        return
    except Exception as e:
        await status_msg.edit_text(f"❌ **Song nahi mila ya YouTube block aaya:** `{str(e)[:180]}`")
        return

    q = VC_QUEUES.setdefault(chat_id, [])
    if VC_ACTIVE.get(chat_id) and q:
        q.append(track)
        await status_msg.edit_text(
            _build_digital_caption(track, requester_name, queued_pos=len(q) - 1),
            reply_markup=vc_controls_keyboard(chat_id, track, paused=VC_PAUSED.get(chat_id, False)),
        )
        return

    q.clear()
    q.append(track)
    try:
        await _start_stream(chat_id, track)
        await _send_now_playing_card(message, status_msg, chat_id, track, requester_name)
    except Exception as e:
        q.clear()
        VC_ACTIVE[chat_id] = False
        VC_PAUSED[chat_id] = False
        err_str = str(e)
        err_low = err_str.lower()
        if "NoActiveGroupCall" in err_str or "GROUPCALL_NOT_FOUND" in err_str:
            await status_msg.edit_text(
                "❌ **Group mein abhi Voice Chat (VC) ON nahi hai!**\n"
                "Pehle group ka Voice Chat start karein, phir gaana play bolein."
            )
        elif "Peer id invalid" in err_str:
            _RESOLVED_PEERS.discard(chat_id)
            await status_msg.edit_text(
                f"❌ **Assistant ID is group (`{chat_id}`) ka peer resolve nahi kar pa rahi hai.**\n"
                "Assistant ID se group mein 1 message bhej kar dobara `/play` karein."
            )
        elif isinstance(e, asyncio.TimeoutError) or "timed out" in err_low:
            await status_msg.edit_text(
                "❌ **VC join / stream mein `Request timed out` aaya.**\n"
                "10s ruk kar dobara try karein ya group Voice Chat restart karein."
            )
        else:
            await status_msg.edit_text(f"❌ **VC par play karne mein error aaya:** `{err_str[:180]}`")


async def handle_vc_control(chat_id: int, action: str, reply_target: Optional[Message] = None) -> str:
    if not ASSISTANT_READY or not call_py:
        msg = "⚠️ VC Assistant active nahi hai (`STRING_SESSION` set nahi hai)."
        if reply_target:
            await reply_target.reply_text(msg)
        return msg

    try:
        if action == "pause":
            await call_py.pause_stream(chat_id)
            VC_PAUSED[chat_id] = True
            msg = "⏸ **VC Music Pause kar diya gaya hai.**"
        elif action == "resume":
            await call_py.resume_stream(chat_id)
            VC_PAUSED[chat_id] = False
            msg = "▶️ **VC Music Resume kar diya gaya hai.**"
        elif action == "skip":
            nxt = await _play_next_in_queue(chat_id)
            msg = f"⏭ **Skipped! Ab baj raha hai:** {nxt['title']}" if nxt else "⏹ **Queue khatam ho gayi, Assistant VC se nikal gayi.**"
        elif action == "autoplay":
            cur = not bool(VC_AUTOPLAY.get(chat_id, False))
            VC_AUTOPLAY[chat_id] = cur
            msg = "🔁 **Autoplay ON kar diya gaya hai ✅**" if cur else "🔁 **Autoplay OFF kar diya gaya hai ❌**"
        elif action == "addit":
            q = VC_QUEUES.get(chat_id) or []
            if q:
                top = dict(q[0])
                top["requester"] = "ADD IT"
                q.append(top)
                msg = f"➕ **Added again to queue (#{len(q) - 1}):** {top.get('title', 'Track')}"
            else:
                msg = "ℹ️ Abhi queue khali hai."
        elif action == "status":
            q = VC_QUEUES.get(chat_id) or []
            cur_t = q[0].get("title", "None") if q else "None"
            msg = f"🎵 **Now:** {cur_t} | **Queue:** {max(0, len(q) - 1)}"
        else:
            VC_QUEUES.pop(chat_id, None)
            VC_ACTIVE[chat_id] = False
            VC_PAUSED[chat_id] = False
            if _PYTGCALLS_VER == 2:
                await call_py.leave_call(chat_id)
            else:
                await call_py.leave_group_call(chat_id)
            msg = "⏹ **Music band kar diya aur Assistant VC se nikal gayi.**"
    except Exception as e:
        msg = f"❌ Control error: `{str(e)[:150]}`"

    if reply_target:
        await reply_target.reply_text(msg)
    return msg


async def handle_vc_callback(query: CallbackQuery) -> bool:
    data = query.data or ""
    if not data.startswith("vc_") and not data.startswith("ADMIN "):
        return False
    if not query.message:
        await query.answer("Invalid chat.", show_alert=True)
        return True

    chat_id = query.message.chat.id
    if data.startswith("vc_"):
        action = data.replace("vc_", "", 1)
    else:
        payload = data.replace("ADMIN ", "", 1)
        parts = payload.split("|", 1)
        action = parts[0].strip().lower()
        if len(parts) == 2:
            try:
                chat_id = int(parts[1].strip())
            except ValueError:
                pass

    res = await handle_vc_control(chat_id, action)
    await query.answer(res.replace("*", "").replace("`", "")[:180], show_alert=False)

    if action in ("pause", "resume", "autoplay", "skip"):
        q = VC_QUEUES.get(chat_id) or []
        track = q[0] if q else {"title": "Track", "duration": "0:00"}
        try:
            await query.message.edit_reply_markup(
                reply_markup=vc_controls_keyboard(chat_id, track, paused=bool(VC_PAUSED.get(chat_id, False)))
            )
        except Exception:
            pass
    elif action == "stop":
        try:
            if query.message.caption is not None:
                await query.message.edit_caption(caption=res, reply_markup=None)
            else:
                await query.message.edit_text(res, reply_markup=None)
        except Exception:
            pass
    return True


async def handle_vc_status(message: Message) -> None:
    asst_info = "Not Connected"
    if ASSISTANT_READY and assistant:
        try:
            me = await asyncio.wait_for(assistant.get_me(), timeout=3.0)
            asst_info = f"Active ({me.first_name} | ID: {me.id})"
        except Exception:
            asst_info = "Active"

    pytg_info = f"v{_PYTGCALLS_VER}" if _PYTGCALLS_VER else "Not Installed"
    yt_info = "Installed" if yt_dlp else "Missing"
    ff_code = await asyncio.create_subprocess_exec(
        "ffmpeg", "-version",
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    await ff_code.wait()
    ff_info = "Installed" if ff_code.returncode == 0 else "Missing"

    await message.reply_text(
        "📊 **VC Assistant Diagnostics:**\n\n"
        f"• **Assistant Status:** {asst_info}\n"
        f"• **PyTgCalls:** {pytg_info} ✅\n"
        f"• **yt-dlp:** {yt_info} ✅\n"
        f"• **FFmpeg:** {ff_info} ✅\n"
        f"• **cookies.txt:** {get_cookies_status()}\n"
        f"• **Music API:** {get_music_api_status()}"
    )


def register_vc_handlers(app: Client) -> None:
    @app.on_message(filters.command(["vcstatus"]) & filters.group)
    async def _vcstatus_cmd(_client: Client, message: Message):
        await handle_vc_status(message)

    @app.on_message(filters.command(["vcpause"]) & filters.group)
    async def _vcpause_cmd(_client: Client, message: Message):
        await handle_vc_control(message.chat.id, "pause", reply_target=message)

    @app.on_message(filters.command(["vcresume"]) & filters.group)
    async def _vcresume_cmd(_client: Client, message: Message):
        await handle_vc_control(message.chat.id, "resume", reply_target=message)

    @app.on_message(filters.command(["vcskip"]) & filters.group)
    async def _vcskip_cmd(_client: Client, message: Message):
        await handle_vc_control(message.chat.id, "skip", reply_target=message)

    @app.on_message(filters.command(["vcstop"]) & filters.group)
    async def _vcstop_cmd(_client: Client, message: Message):
        await handle_vc_control(message.chat.id, "stop", reply_target=message)
