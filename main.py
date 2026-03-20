import array
import asyncio
import math
import re
import ssl
import logging
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import StreamingResponse
from contextlib import asynccontextmanager

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger(__name__)

TOP_URL = "https://playerservices.streamtheworld.com/api/livestream-redirect/NZME_31AAC.m3u8"
ALEXA_STREAM_URL = "https://newstalk.ronz.link/stream"
PROXY_PORT = 8402  # local CONNECT proxy; routes every ffmpeg HTTPS connection via DoH
CHUNK_SIZE = 16384
MP3_BYTES_PER_SECOND = 128 * 1024 / 8  # 128 kbps => 16000 B/s
# Legacy fixed interval (fallback now uses per-packet pacing below)
WAITING_CHUNK_INTERVAL = CHUNK_SIZE / MP3_BYTES_PER_SECOND
STARVED_AFTER_SECONDS = 30.0  # dead-man switch for hung ffmpeg; status gate is primary
BEEP_AFTER_LOSS_SECONDS = 10.0
STABLE_STREAM_SECONDS = 45.0
CLIENT_QUEUE_MAX = 2500  # large buffer: ~0.6 seconds at 128kbps, absorbs Alexa rebuffer spikes
CLIENT_PREROLL_BYTES = 64000  # ~4 seconds at 128 kbps
CLIENT_PREROLL_TIMEOUT = 8.0
WAITING_AUDIO: bytes = b""  # MP3 loop played while reconnecting, populated at startup
SILENCE_AUDIO: bytes = b""  # silent MP3 loop played before escalating to beep
WAITING_PACKETS: list[bytes] = []
SILENCE_PACKETS: list[bytes] = []

FETCH_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; ZBProxy) AppleWebKit/537.36",
}

state = {
    "ffmpeg_proc": None,
    "status": "starting",
    "restarts": 0,
    "clients": 0,
    "current_url": None,
    "rate_limited": 0,
    "last_audio_ts": 0.0,
    "dropped_chunks": 0,
}

# Signal from stream() to supervisor() to skip the remaining backoff sleep.
# Set when a client connects while the stream is down; cleared at start of each sleep.
reconnect_now: asyncio.Event  # initialised in lifespan()

# All connected clients receive chunks via their own queue
client_queues: set[asyncio.Queue] = set()
client_queues_lock = asyncio.Lock()


# ---------------------------------------------------------------------------
# Waiting-tone generation
# ---------------------------------------------------------------------------

def _make_waiting_pcm() -> bytes:
    """Generate 4 s of 44100 Hz stereo 16-bit PCM waiting tone.

    Pattern: 440 Hz tone for 0.35 s, then 0.15 s silence (repeats).
    This is easy to hear on smart speakers but still unobtrusive.
    """
    rate = 44100
    freq = 440
    total = int(rate * 4.0)
    buf = array.array('h')
    for i in range(total):
        phase = (i / rate) % 0.5
        if phase < 0.35:
            v = int(32767 * 0.55 * math.sin(2 * math.pi * freq * i / rate))
        else:
            v = 0
        buf.append(v)  # left channel
        buf.append(v)  # right channel
    return buf.tobytes()


async def generate_waiting_audio() -> bytes:
    """Encode the waiting-tone PCM to 128 kbps MP3 via ffmpeg."""
    loop = asyncio.get_event_loop()
    pcm = await loop.run_in_executor(None, _make_waiting_pcm)
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-f", "s16le", "-ar", "44100", "-ac", "2", "-i", "pipe:0",
        "-c:a", "libmp3lame", "-b:a", "128k",
        "-f", "mp3", "pipe:1",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    data, _ = await proc.communicate(input=pcm)
    if not data:
        log.warning("waiting-audio generation failed; no tone will play while reconnecting")
        return b""
    data = _sanitize_mp3_stream_bytes(data, "waiting-audio")
    log.info(f"waiting-audio buffer ready: {len(data)} bytes")
    return data


async def generate_silence_audio() -> bytes:
    """Generate a silent MP3 loop used before escalating to beep tone."""
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
        "-t", "4",
        "-c:a", "libmp3lame", "-b:a", "128k",
        "-f", "mp3", "pipe:1",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    data, _ = await proc.communicate()
    if not data:
        log.warning("silence-audio generation failed")
        return b""
    data = _sanitize_mp3_stream_bytes(data, "silence-audio")
    log.info(f"silence-audio buffer ready: {len(data)} bytes")
    return data


def _sanitize_mp3_stream_bytes(data: bytes, label: str) -> bytes:
    """Remove container metadata and align to first MPEG frame for safe looping."""
    if data.startswith(b"ID3") and len(data) >= 10:
        flags = data[5]
        tag_size = (
            ((data[6] & 0x7F) << 21)
            | ((data[7] & 0x7F) << 14)
            | ((data[8] & 0x7F) << 7)
            | (data[9] & 0x7F)
        )
        cut = 10 + tag_size + (10 if (flags & 0x10) else 0)
        if cut < len(data):
            data = data[cut:]
            log.info(f"{label}: stripped ID3v2 tag ({cut} bytes)")

    sync = 0
    while sync + 1 < len(data):
        if data[sync] == 0xFF and (data[sync + 1] & 0xE0) == 0xE0:
            break
        sync += 1
    if sync > 0 and sync < len(data):
        data = data[sync:]
        log.info(f"{label}: trimmed {sync} leading non-frame bytes")
    return data


BITRATES_MPEG1_L3 = {
    0b0001: 32,
    0b0010: 40,
    0b0011: 48,
    0b0100: 56,
    0b0101: 64,
    0b0110: 80,
    0b0111: 96,
    0b1000: 112,
    0b1001: 128,
    0b1010: 160,
    0b1011: 192,
    0b1100: 224,
    0b1101: 256,
    0b1110: 320,
}

SAMPLE_RATES_MPEG1 = {
    0b00: 44100,
    0b01: 48000,
    0b10: 32000,
}


def _mp3_frame_length(buf: bytes, i: int) -> int:
    """Return MPEG1-L3 frame length at index *i*, or 0 if not a valid header."""
    if i + 4 > len(buf):
        return 0
    b0, b1, b2 = buf[i], buf[i + 1], buf[i + 2]
    if b0 != 0xFF or (b1 & 0xE0) != 0xE0:
        return 0
    version_id = (b1 >> 3) & 0b11
    layer = (b1 >> 1) & 0b11
    bitrate_idx = (b2 >> 4) & 0b1111
    sr_idx = (b2 >> 2) & 0b11
    padding = (b2 >> 1) & 0b1
    # We emit MPEG1 Layer III via libmp3lame.
    if version_id != 0b11 or layer != 0b01:
        return 0
    bitrate_kbps = BITRATES_MPEG1_L3.get(bitrate_idx)
    sample_rate = SAMPLE_RATES_MPEG1.get(sr_idx)
    if not bitrate_kbps or not sample_rate:
        return 0
    return int((144000 * bitrate_kbps) // sample_rate + padding)


def _extract_mp3_frames(data: bytes) -> tuple[list[bytes], bytes]:
    """Extract complete MP3 frames from data, returning (frames, remainder)."""
    frames: list[bytes] = []
    i = 0
    n = len(data)
    while i + 4 <= n:
        flen = _mp3_frame_length(data, i)
        if flen <= 0:
            i += 1
            continue
        if i + flen > n:
            break
        frames.append(data[i:i + flen])
        i += flen
    return frames, data[i:]


def _packetize_mp3(buf: bytes, target_bytes: int = CHUNK_SIZE) -> list[bytes]:
    """Convert MP3 bytes into packets made of whole frames only."""
    frames, _ = _extract_mp3_frames(buf)
    if not frames:
        return [buf] if buf else []
    out: list[bytes] = []
    cur = bytearray()
    for fr in frames:
        if cur and len(cur) + len(fr) > target_bytes:
            out.append(bytes(cur))
            cur.clear()
        cur.extend(fr)
    if cur:
        out.append(bytes(cur))
    return out


async def waiting_broadcaster():
    """Feed fallback audio when real audio is absent.

    Activates when ffmpeg is not streaming (connecting / restarting / failed)
    OR when ffmpeg claims to be streaming but hasn't emitted audio for
    STARVED_AFTER_SECONDS (dead-man switch for hung processes).

    Critically: we do NOT activate during normal HLS inter-segment gaps
    (~10 s waits for the next segment to be published).  Keying on
    state["status"] rather than a short audio timestamp prevents silence
    packets being injected into the client queue between segments.
    """
    pos = 0
    current_mode = "none"
    loop = asyncio.get_running_loop()
    while True:
        lost_for = loop.time() - state["last_audio_ts"]
        # Primary gate: ffmpeg is not running.  Secondary: hung ffmpeg (30 s).
        audio_starved = (state["status"] != "streaming") or (lost_for > STARVED_AFTER_SECONDS)
        if audio_starved:
            if lost_for >= BEEP_AFTER_LOSS_SECONDS:
                packets = WAITING_PACKETS
                mode = "beep"
            else:
                packets = SILENCE_PACKETS
                mode = "silence"

            if not packets:
                await asyncio.sleep(0.1)
                continue

            if mode != current_mode:
                log.info(f"waiting_broadcaster: mode {current_mode!r} -> {mode!r} (lost_for={lost_for:.1f}s, status={state['status']!r})")
                pos = 0
                current_mode = mode

            await broadcast(packets[pos])
            packet_sleep = max(0.02, len(packets[pos]) / MP3_BYTES_PER_SECOND)
            pos += 1
            if pos >= len(packets):
                pos = 0
            await asyncio.sleep(packet_sleep)
        else:
            pos = 0
            current_mode = "none"
            await asyncio.sleep(0.1)


# ---------------------------------------------------------------------------
# DNS / network helpers
# ---------------------------------------------------------------------------

# Simple TTL cache so we don't hit dns.google on every HLS segment fetch.
_doh_cache: dict[str, tuple[str, float]] = {}  # hostname -> (ip, expiry_monotonic)
DOH_CACHE_TTL = 120.0  # seconds; CDN IPs are stable for many minutes


async def _doh_resolve(hostname: str) -> str | None:
    """Return the first A-record IP for hostname via Google DNS-over-HTTPS.

    Results are cached for DOH_CACHE_TTL seconds to avoid a round-trip to
    dns.google on every HLS segment request (ffmpeg fetches ~1 segment/2s).
    """
    import time as _time
    now = _time.monotonic()
    cached = _doh_cache.get(hostname)
    if cached and now < cached[1]:
        return cached[0]
    try:
        async with httpx.AsyncClient(timeout=5) as c:
            r = await c.get(
                "https://dns.google/resolve",
                params={"name": hostname, "type": "A"},
            )
            for rec in r.json().get("Answer", []):
                if rec.get("type") == 1:  # A record
                    ip = rec["data"]
                    _doh_cache[hostname] = (ip, now + DOH_CACHE_TTL)
                    log.debug(f"DoH resolved {hostname} -> {ip} (cached {DOH_CACHE_TTL}s)")
                    return ip
    except Exception as e:
        log.debug(f"DoH lookup failed: {e}")
    return None


async def _fetch_with_doh_fallback(url: str, follow_redirects: bool = True) -> httpx.Response:
    """GET url normally; on ConnectError retry via DoH-resolved IP.

    The local DNS server occasionally serves stale IPs for CDN hostnames.
    When that causes a ConnectError we re-resolve using Google DoH and retry,
    passing the original hostname as the Host header so the CDN routes correctly.
    The SSL context skips SNI hostname verification (cert is for the domain, not
    the raw IP), but still validates the full certificate chain.
    """
    try:
        async with httpx.AsyncClient(
            follow_redirects=follow_redirects, timeout=15, headers=FETCH_HEADERS
        ) as c:
            return await c.get(url)
    except httpx.ConnectError:
        hostname = urlparse(url).hostname
        log.warning(f"ConnectError for {hostname} -- trying DoH DNS fallback...")
        ip = await _doh_resolve(hostname)
        if not ip:
            raise
        log.info(f"DoH resolved {hostname} -> {ip}")
        fallback_url = url.replace(f"://{hostname}", f"://{ip}", 1)
        # Disable SNI hostname check: cert is issued to the domain, not the IP
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        async with httpx.AsyncClient(
            follow_redirects=follow_redirects, timeout=15,
            headers={**FETCH_HEADERS, "Host": hostname},
            verify=ctx,
        ) as c:
            return await c.get(fallback_url)


# ---------------------------------------------------------------------------
# Broadcast helper
# ---------------------------------------------------------------------------

async def broadcast(chunk: bytes):
    """Broadcast MP3 chunk to all connected clients.

    Keep this path non-blocking: Alexa may open extra probe connections that can
    stop reading, and one stalled queue must not delay active listeners.
    """
    async with client_queues_lock:
        for q in client_queues:
            try:
                q.put_nowait(chunk)
                continue
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                    q.put_nowait(chunk)
                    state["dropped_chunks"] += 1
                except (asyncio.QueueEmpty, asyncio.QueueFull):
                    pass


# ---------------------------------------------------------------------------
# Stream URL resolver
# ---------------------------------------------------------------------------

async def get_stream_url() -> str | None:
    """Resolve top-level redirect to actual HLS playlist URL."""
    try:
        # Important: do not auto-follow here. We only need the redirect target,
        # and following the full chain can fail when an intermediate CDN hostname
        # resolves badly.
        r = await _fetch_with_doh_fallback(TOP_URL, follow_redirects=False)
        if r.status_code == 429:
            state["rate_limited"] += 1
            log.warning(f"top-level fetch: rate-limited (429), total={state['rate_limited']}")
            return None
        if 300 <= r.status_code < 400:
            loc = r.headers.get("location")
            if loc and loc.startswith("https://"):
                log.info(f"top-level redirect: {r.status_code} -> {loc[:90]}")
                return loc
            log.warning(f"top-level redirect missing/invalid location, status={r.status_code}")
            return None
        if r.status_code >= 400:
            log.warning(f"top-level fetch: error status={r.status_code}")
            return None
        log.info(f"top-level fetch: status={r.status_code}")
        match = re.search(r'(https://\S+\.m3u8)', r.text)
        if match:
            return match.group(1)
        if r.url and str(r.url) != TOP_URL:
            return str(r.url)
    except httpx.ConnectError as e:
        log.error(f"get_stream_url connect error (DoH also failed): {e}")
    except httpx.TimeoutException as e:
        log.error(f"get_stream_url timeout: {e}")
    except Exception as e:
        log.error(f"get_stream_url error: {type(e).__name__}: {e}")
    return None


# ---------------------------------------------------------------------------
# Local CONNECT proxy -- routes ALL ffmpeg HTTPS connections via DoH IPs
# ---------------------------------------------------------------------------
# ffmpeg uses system DNS for every HLS fetch (top-level playlist, sub-playlists,
# segment URLs).  All those hostnames can resolve to different refused IPs under
# the local DNS server.  Rather than juggling per-URL IP substitution, we run a
# tiny HTTP CONNECT proxy on 127.0.0.1:PROXY_PORT.  When ffmpeg sends CONNECT
# for any hostname, the proxy DoH-resolves it and tunnels raw TCP.  TLS is
# end-to-end between ffmpeg and the CDN (cert SNI matches the hostname), so no
# verify-override is needed.

async def _proxy_pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter):
    try:
        while True:
            data = await src.read(65536)
            if not data:
                break
            dst.write(data)
            await dst.drain()
    except Exception:
        pass
    finally:
        try:
            dst.close()
            await dst.wait_closed()
        except Exception:
            pass


async def _handle_proxy_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        first_line = await asyncio.wait_for(reader.readline(), timeout=10)
        req = first_line.decode(errors="replace").strip()
        if not req.upper().startswith("CONNECT "):
            writer.write(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
            await writer.drain()
            return
        _, hostport, _ = req.split(" ", 2)
        host, port_s = (hostport.rsplit(":", 1) + ["443"])[:2]
        port = int(port_s)
        # drain remaining request headers
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5)
            if line in (b"\r\n", b"\n", b""):
                break
        ip = await _doh_resolve(host)
        target = ip if ip else host
        if ip:
            log.debug(f"proxy: CONNECT {host}:{port} -> {ip}")
        try:
            rem_r, rem_w = await asyncio.wait_for(
                asyncio.open_connection(target, port), timeout=10
            )
        except Exception as e:
            log.warning(f"proxy: cannot reach {host}:{port} (via {target}): {e}")
            writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
            await writer.drain()
            return
        writer.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
        await writer.drain()
        await asyncio.gather(_proxy_pipe(reader, rem_w), _proxy_pipe(rem_r, writer))
    except Exception as e:
        log.debug(f"proxy client error: {e}")
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def run_doh_proxy():
    """Run the local CONNECT proxy until cancelled."""
    server = await asyncio.start_server(
        _handle_proxy_client, "127.0.0.1", PROXY_PORT, reuse_address=True
    )
    log.info(f"DoH CONNECT proxy listening on 127.0.0.1:{PROXY_PORT}")
    async with server:
        await server.serve_forever()


# ---------------------------------------------------------------------------
# ffmpeg subprocess
# ---------------------------------------------------------------------------

async def run_ffmpeg(stream_url: str) -> asyncio.subprocess.Process:
    """Launch ffmpeg subprocess, routing all connections via the local DoH proxy."""
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "warning",
        "-reconnect", "1",
        "-reconnect_streamed", "1",
        "-reconnect_delay_max", "10",
        "-http_proxy", f"http://127.0.0.1:{PROXY_PORT}",
        "-i", stream_url,
        "-vn",
        "-c:a", "libmp3lame",
        "-b:a", "128k",
        "-f", "mp3",
        "pipe:1",
    ]
    log.info(f"launching ffmpeg: {stream_url[:80]}")
    return await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def read_stderr(proc):
    """Log ffmpeg stderr without blocking."""
    ignored_once = False
    async for line in proc.stderr:
        msg = line.decode(errors="replace").strip()
        # Known benign HLS demuxer limitation -- only log once.
        if "Changing ID3 metadata in HLS audio elementary stream is not implemented" in msg:
            if not ignored_once:
                log.info("ffmpeg: known HLS ID3 metadata warning (suppressed thereafter)")
                ignored_once = True
            continue
        log.warning(f"ffmpeg: {msg}")


# ---------------------------------------------------------------------------
# Supervisor
# ---------------------------------------------------------------------------

async def supervisor():
    """Manage ffmpeg lifecycle -- restart on failure with backoff."""
    restart_backoff = 5
    while True:
        log.info("supervisor: fetching stream URL...")
        state["status"] = "connecting"

        stream_url = None
        fetch_delay = 10
        for attempt in range(20):
            stream_url = await get_stream_url()
            if stream_url:
                break
            log.warning(f"URL fetch attempt {attempt+1}/20 failed, waiting {fetch_delay}s...")
            await asyncio.sleep(fetch_delay)
            fetch_delay = min(fetch_delay + 5, 30)

        if not stream_url:
            log.error("failed to get stream URL after 20 attempts, waiting 60s")
            state["status"] = "failed"
            await asyncio.sleep(60)
            continue

        state["current_url"] = stream_url
        state["status"] = "streaming"
        had_audio = False
        run_started = asyncio.get_running_loop().time()

        try:
            proc = await run_ffmpeg(stream_url)
            state["ffmpeg_proc"] = proc
            # Reset the starvation clock as soon as ffmpeg launches so that
            # waiting_broadcaster does not inject beep frames into client queues
            # during the 1-3 s HLS buffering phase before the first MP3 frame.
            state["last_audio_ts"] = asyncio.get_running_loop().time()
            asyncio.create_task(read_stderr(proc))
            pending = b""
            next_send_at = asyncio.get_running_loop().time()

            while True:
                chunk = await proc.stdout.read(CHUNK_SIZE)
                if not chunk:
                    break
                pending += chunk
                frames, pending = _extract_mp3_frames(pending)
                if not frames:
                    continue
                had_audio = True
                state["last_audio_ts"] = asyncio.get_running_loop().time()
                pkt = bytearray()
                for fr in frames:
                    if pkt and len(pkt) + len(fr) > CHUNK_SIZE:
                        await broadcast(bytes(pkt))
                        pkt_dur = len(pkt) / MP3_BYTES_PER_SECOND
                        next_send_at += pkt_dur
                        delay = next_send_at - asyncio.get_running_loop().time()
                        if delay > 0:
                            await asyncio.sleep(delay)
                        pkt.clear()
                    pkt.extend(fr)
                if pkt:
                    await broadcast(bytes(pkt))
                    pkt_dur = len(pkt) / MP3_BYTES_PER_SECOND
                    next_send_at += pkt_dur
                    delay = next_send_at - asyncio.get_running_loop().time()
                    if delay > 0:
                        await asyncio.sleep(delay)

            await proc.wait()
            rc = proc.returncode
            log.warning(f"ffmpeg exited with code {rc}")

        except Exception as e:
            log.error(f"supervisor ffmpeg error: {e}")
        finally:
            state["ffmpeg_proc"] = None
            state["status"] = "restarting"
            state["restarts"] += 1
            state["current_url"] = None

        run_for = asyncio.get_running_loop().time() - run_started
        if had_audio and run_for >= STABLE_STREAM_SECONDS:
            restart_backoff = 5
            log.info(f"stream was stable for {run_for:.1f}s; reset reconnect delay to 5s")
        else:
            restart_backoff = min(max(restart_backoff * 2, 10), 30)
            log.info(
                f"short/failed run (audio={had_audio}, {run_for:.1f}s); "
                f"next reconnect delay={restart_backoff}s"
            )

        log.info(f"restart #{state['restarts']}, waiting {restart_backoff}s before reconnecting...")
        # waiting_broadcaster keeps clients fed; a client connecting while we are
        # down sets reconnect_now so we skip the remaining wait and retry sooner.
        reconnect_now.clear()
        try:
            await asyncio.wait_for(reconnect_now.wait(), timeout=restart_backoff)
            log.info("reconnect demanded by new client – skipping remaining backoff")
        except asyncio.TimeoutError:
            pass


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    global WAITING_AUDIO, SILENCE_AUDIO, WAITING_PACKETS, SILENCE_PACKETS, reconnect_now
    reconnect_now = asyncio.Event()
    WAITING_AUDIO = await generate_waiting_audio()
    SILENCE_AUDIO = await generate_silence_audio()
    WAITING_PACKETS = _packetize_mp3(WAITING_AUDIO)
    SILENCE_PACKETS = _packetize_mp3(SILENCE_AUDIO)
    state["last_audio_ts"] = asyncio.get_running_loop().time()
    proxy_task = asyncio.create_task(run_doh_proxy())
    sup_task = asyncio.create_task(supervisor())
    wait_task = asyncio.create_task(waiting_broadcaster())
    yield
    proxy_task.cancel()
    sup_task.cancel()
    wait_task.cancel()
    if state["ffmpeg_proc"]:
        state["ffmpeg_proc"].terminate()


app = FastAPI(lifespan=lifespan)


def _alexa_play_response() -> dict:
    return {
        "version": "1.0",
        "response": {
            "shouldEndSession": True,
            "directives": [
                {
                    "type": "AudioPlayer.Play",
                    "playBehavior": "REPLACE_ALL",
                    "audioItem": {
                        "stream": {
                            "token": "zbproxy-live",
                            "url": ALEXA_STREAM_URL,
                            "offsetInMilliseconds": 0,
                        }
                    },
                }
            ],
        },
    }


def _alexa_stop_response() -> dict:
    return {
        "version": "1.0",
        "response": {
            "shouldEndSession": True,
            "directives": [{"type": "AudioPlayer.Stop"}],
        },
    }


def _alexa_speech_response(text: str, reprompt: str | None = None) -> dict:
    response: dict = {
        "shouldEndSession": reprompt is None,
        "outputSpeech": {"type": "PlainText", "text": text},
    }
    if reprompt is not None:
        response["reprompt"] = {
            "outputSpeech": {"type": "PlainText", "text": reprompt}
        }
    return {"version": "1.0", "response": response}


def _alexa_event_ack_response() -> dict:
    """Minimal ACK for AudioPlayer/System event requests."""
    return {"version": "1.0", "response": {}}


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


@app.post("/alexa")
async def alexa_webhook(request: Request):
    """Alexa Custom Skill HTTPS endpoint.

    Configure this route as the skill endpoint URL:
    https://newstalk.ronz.link/alexa
    """
    body = await request.json()
    req = body.get("request", {})
    req_type = req.get("type")
    session_id = body.get("session", {}).get("sessionId", "unknown")

    log.info(f"Alexa request: {req_type} (session={session_id[:16]}...)")

    # Playback/system callbacks are notifications. Acknowledge with an empty
    # response to avoid Alexa-side protocol errors.
    if req_type in {
        "AudioPlayer.PlaybackStarted",
        "AudioPlayer.PlaybackFinished",
        "AudioPlayer.PlaybackStopped",
        "AudioPlayer.PlaybackFailed",
        "System.ExceptionEncountered",
    }:
        if req_type == "System.ExceptionEncountered":
            err = req.get("error", {})
            log.warning(
                "Alexa system exception: type=%s message=%s",
                err.get("type", "unknown"),
                err.get("message", ""),
            )
        return _alexa_event_ack_response()

    if req_type in {"LaunchRequest", "AudioPlayer.PlaybackNearlyFinished"}:
        log.info("  -> responding with play directive")
        return _alexa_play_response()

    if req_type == "IntentRequest":
        intent = req.get("intent", {})
        name = intent.get("name")
        log.info(f"  -> intent: {name}")
        if name in {"PlayIntent", "AMAZON.ResumeIntent"}:
            return _alexa_play_response()
        if name in {"AMAZON.StopIntent", "AMAZON.CancelIntent", "AMAZON.PauseIntent"}:
            return _alexa_stop_response()
        if name == "AMAZON.HelpIntent":
            return _alexa_speech_response(
                "Say, Alexa, open mango quartz to start the stream.",
                reprompt="Say play to start streaming.",
            )

    if req_type == "SessionEndedRequest":
        log.info("  -> session ended")
        return {"version": "1.0", "response": {}}

    log.warning(f"Alexa: unhandled request type {req_type}")
    return _alexa_speech_response(
        "Sorry, I did not understand that. Say play to start streaming.",
        reprompt="Say play to start streaming.",
    )

@app.head("/stream")
async def stream_head():
    """Respond to Alexa's HEAD probe."""
    return Response(
        status_code=200,
        headers={
            "Content-Type": "audio/mpeg",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Accept-Ranges": "none",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/stream")
async def stream():
    q: asyncio.Queue = asyncio.Queue(maxsize=CLIENT_QUEUE_MAX)

    async with client_queues_lock:
        client_queues.add(q)
        state["clients"] += 1
        # Seed new listeners with immediate valid audio so Alexa receives MP3
        # bytes right away instead of waiting for the next broadcaster tick.
        now = asyncio.get_running_loop().time()
        lost_for = now - state["last_audio_ts"]
        # Mirror the same gate used by waiting_broadcaster.
        audio_starved = (state["status"] != "streaming") or (lost_for > STARVED_AFTER_SECONDS)
        if audio_starved:
            try:
                # Prime with frame-aligned packets only to avoid decoder errors.
                prime_packets = 4
                if lost_for >= BEEP_AFTER_LOSS_SECONDS:
                    src = WAITING_PACKETS
                else:
                    src = SILENCE_PACKETS
                for pkt in src[:prime_packets]:
                    q.put_nowait(pkt)
            except asyncio.QueueFull:
                pass

    # If the supervisor is sleeping in backoff, let it know a listener wants audio.
    if state["status"] != "streaming":
        reconnect_now.set()
    log.info(f"client connected, total={state['clients']}")

    async def generate():
        try:
            # Build a short client-side jitter buffer before first audio frame.
            buffered: list[bytes] = []
            buffered_bytes = 0
            loop = asyncio.get_running_loop()
            deadline = loop.time() + CLIENT_PREROLL_TIMEOUT
            while buffered_bytes < CLIENT_PREROLL_BYTES:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    chunk = await asyncio.wait_for(q.get(), timeout=remaining)
                except asyncio.TimeoutError:
                    break
                buffered.append(chunk)
                buffered_bytes += len(chunk)

            for chunk in buffered:
                yield chunk

            while True:
                try:
                    # waiting_broadcaster keeps queue active; 60 s is a last-resort guard
                    chunk = await asyncio.wait_for(q.get(), timeout=60.0)
                except asyncio.TimeoutError:
                    log.warning("client timed out waiting for audio, closing")
                    break
                yield chunk
        except asyncio.CancelledError:
            pass
        finally:
            async with client_queues_lock:
                client_queues.discard(q)
                state["clients"] = max(0, state["clients"] - 1)
            log.info(f"client disconnected, total={state['clients']}")

    return StreamingResponse(
        generate(),
        media_type="audio/mpeg",
        headers={
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Accept-Ranges": "none",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/health")
async def health():
    return {
        "status": state["status"],
        "restarts": state["restarts"],
        "clients": state["clients"],
        "current_url": state["current_url"],
        "rate_limited": state["rate_limited"],
        "dropped_chunks": state["dropped_chunks"],
    }
