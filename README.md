# ZB Proxy — Reliable Live Stream to Alexa

A FastAPI-based live streaming service that retrieves HLS audio streams and rebroadcasts them as MP3 to multiple clients (web, phones, Alexa), with special handling for DNS resolution issues, buffering glitches, and Alexa AudioPlayer protocol quirks.

**Current Status:** Stable playback on Alexa devices without gaps or stuttering.

## Overview

ZB Proxy solves a critical reliability problem: the ZB News live stream frequently suffered from 10-second audio gaps when accessed through Alexa voice control. The root causes were:

1. **Stale system DNS IPs** — CDN hostname resolution returned obsolete IPs, ffmpeg connection failures
2. **HLS timing confusion** — Inter-segment delays (normal HLS behavior) triggered false fallback audio
3. **Bursty MP3 frame delivery** — ffmpeg output arrived in unpredictable bursts, causing client underruns
4. **Alexa protocol handling** — Missing ACK responses to playback callbacks caused device-side exceptions and retries

All issues have been resolved. The service now plays continuously without audible gaps.

## Architecture

### Components

```
┌─────────────────────────────────────────────────────────────┐
│  ZB Proxy Service (FastAPI on port 8400)                   │
│                                                              │
│  ┌────────────────────────────────────────────────────────┐ │
│  │  Supervisor (async loop)                               │ │
│  │  ├─ Fetches HLS playlist URL (with DoH DNS fallback)  │ │
│  │  ├─ Spawns ffmpeg audio transcode (HLS → MP3)         │ │
│  │  ├─ Extracts MP3 frames                                │ │
│  │  ├─ Paces broadcasts at 128 kbps (media-clock timing) │ │
│  │  └─ Supervises process restart on failure              │ │
│  └────────────────────────────────────────────────────────┘ │
│                           ↓                                     │
│  ┌────────────────────────────────────────────────────────┐ │
│  │  Broadcast System (per-client queues)                  │ │
│  │  ├─ Client connects to /stream GET                     │ │
│  │  ├─ Prerolls 4 seconds of audio (64KB buffer)          │ │
│  │  ├─ Streams MP3 frames at paced rate                   │ │
│  │  ├─ Skips stalled clients (drops oldest frame only)    │ │
│  │  └─ Disconnects on 60s timeout                         │ │
│  └────────────────────────────────────────────────────────┘ │
│                           ↓                                     │
│  ┌────────────────────────────────────────────────────────┐ │
│  │  Alexa Custom Skill Integration                        │ │
│  │  ├─ /alexa POST — Plays stream via AudioPlayer        │ │
│  │  ├─ Handles LaunchRequest, PlayIntent, StopIntent     │ │
│  │  ├─ ACKs playback/system events (no speech payloads)   │ │
│  │  └─ Routes via https://newstalk.ronz.link/alexa        │ │
│  └────────────────────────────────────────────────────────┘ │
│                           ↓                                     │
│  ┌────────────────────────────────────────────────────────┐ │
│  │  Local CONNECT Proxy (port 8402)                       │ │
│  │  ├─ Intercepts all ffmpeg HTTPS connections           │ │
│  │  ├─ DoH-resolves hostnames (bypasses system DNS)       │ │
│  │  ├─ Tunnels TCP to resolved IPs                        │ │
│  │  └─ Caches results (120s TTL)                          │ │
│  └────────────────────────────────────────────────────────┘ │
│                           ↓                                     │
│  Clients: mpv, VLC, Alexa, web browsers, mobile              │
└─────────────────────────────────────────────────────────────┘
```

### Key Configuration

| Parameter | Value | Purpose |
|-----------|-------|---------|
| ffmpeg bitrate | 128 kbps | streaming efficiency |
| client queue depth | 2500 frames | buffer Alexa's variable consumption |
| preroll | 64 KB (~4s) | smooth Alexa start-up |
| pacing delay max | 256ms per packet | smooth burst delivery to media clock |
| DoH cache TTL | 120s | avoid per-segment DNS latency |
| CONNECT proxy port | 8402 | local bypass for stale system DNS |

## Issues Resolved

### 1. Stale System DNS IPs (CRITICAL)

**Problem:**
- System DNS returned obsolete IPs for CDN hostnames
- ffmpeg connection attempts failed: `Connection refused`
- Fallback audio activated prematurely

**Solution:**
- Implemented local CONNECT proxy on port 8402
- All ffmpeg HTTPS connections routed through proxy: `ffmpeg ... -http_proxy http://127.0.0.1:8402`
- Proxy intercepts CONNECT requests, DoH-resolves hostnames, tunnels TCP to resolved IPs
- DoH uses Google's public DNS (dns.google/resolve API)
- 120-second TTL cache prevents per-segment lookups

**Impact:** 
- DNS resolution now bypasses system entirely
- ffmpeg connects consistently to correct CDN IPs
- Zero connection-timeout failures

---

### 2. HLS Timing False Positives (SUBTLE BUG)

**Problem:**
- HLS segments are ~10 seconds each
- ffmpeg buffers 1-3 seconds before first segment
- Code was triggering fallback audio if no new frames arrived after 1 second
- Every inter-segment gap triggered false silence injection

**Solution:**
- Changed fallback activation from timestamp-based to **status-gated**:
  - Old: `if (now - last_audio_ts) > 1.0 second → fallback`
  - New: `if (status != "streaming") or (lost_for > 30s) → fallback`
- Primary gate is status check (only fallback during genuine outages)
- Secondary dead-man switch: 30-second absolute delay
- Result: no false silence during normal HLS gaps

**Impact:**
- Clients never hear beep/silence between segments
- Fallback only activates on real ffmpeg hangs

---

### 3. Bursty MP3 Frame Delivery (AUDIO UNDERRUN ROOT CAUSE)

**Problem:**
- ffmpeg produces frames in unpredictable bursts
- Supervisor loop reads 16KB chunks, extracts all MP3 frames, broadcasts all at once
- Clients received 200ms of audio, then 50ms silence, then 200ms audio, etc.
- Media players (mpv, Alexa) call this an "Audio device underrun"

**Solution:**
- Added **media-clock pacing** to supervisor broadcast loop
- Each packet broadcasted calculates its duration: `duration = len(packet) / 16000 bytes/sec`
- Supervisor sleeps for that duration before sending next packet
- Example: 4096-byte packet = 256ms audio → sleep 256ms before next packet
- Result: smooth steady-state delivery at 128 kbps

**Code Example:**
```python
pkt_dur = len(pkt) / MP3_BYTES_PER_SECOND  # duration in seconds
next_send_at += pkt_dur
delay = next_send_at - asyncio.get_running_loop().time()
if delay > 0:
    await asyncio.sleep(delay)
```

**Impact:**
- `mpv` reports zero underruns
- Audio is smooth without jitter

---

### 4. Alexa Protocol Callback Errors (PLAYBACK INTERRUPTIONS)

**Problem:**
- Alexa AudioPlayer generates callbacks during playback:
  - `AudioPlayer.PlaybackStarted`
  - `AudioPlayer.PlaybackFinished`
  - `System.ExceptionEncountered`
- Server was responding with speech payloads to these notifications
- Alexa device interpreted responses as protocol errors → retried → disconnected → reconnected
- Visible effect: playback gaps, "System.ExceptionEncountered" in logs

**Solution:**
- Added explicit handler for playback/system callbacks
- All these events now return **empty ACK response**:
  ```python
  if req_type in {
      "AudioPlayer.PlaybackStarted",
      "AudioPlayer.PlaybackFinished",
      "AudioPlayer.PlaybackStopped",
      "AudioPlayer.PlaybackFailed",
      "System.ExceptionEncountered",
  }:
      return _alexa_event_ack_response()  # {"version": "1.0", "response": {}}
  ```
- Alexa device recognizes proper ACK format → continues playback

**Impact:**
- No more device-side exceptions
- Continuous playback without interruptions

---

### 5. Small Client Queue → Frame Drops (REGRESSED AND FIXED)

**Problem (in second patch iteration):**
- Accidentally reduced queue size from 2000 → 600 frames
- Alexa's variable consumption rate caused queue overflow
- Frames were dropped to make room → gaps returned

**Solution:**
- Increased `CLIENT_QUEUE_MAX = 2500` — large enough to buffer Alexa rebuffering spikes
- Combined with media-clock pacing, ensures no frame drops under normal Alexa usage

**Impact:**
- Queue never fills even with Alexa reconnects
- Reliable playback restored

---

## Installation & Setup

### Prerequisites

- Python 3.9+
- ffmpeg with libmp3lame codec
- asyncio-compatible OS (Linux/macOS)
- Systemd (optional, for service management)

### Quick Start

```bash
# Clone or download source
cd /home/ron/venvs/zbproxy

# Create venv
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install fastapi uvicorn httpx

# Run locally
python main.py

# Service will start on http://localhost:8400
# Stream available at: http://localhost:8400/stream
```

### systemd Service

Create `/etc/systemd/system/zbproxy.service`:

```ini
[Unit]
Description=ZB Proxy - Reliable Live Stream to Alexa
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ron
WorkingDirectory=/home/ron/venvs/zbproxy
ExecStart=/home/ron/venvs/zbproxy/venv/bin/python main.py
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable zbproxy
sudo systemctl start zbproxy
sudo systemctl status zbproxy
```

### Alexa Skill Setup

1. **AWS Developer Console** → Alexa Skills Kit
2. **Create Custom Skill:**
   - Skill name: `mango quartz`
   - Endpoint: `https://newstalk.ronz.link/alexa`
3. **Interaction Model:**
   - Import `alexa-interaction-model.json`
   - Intents: PlayIntent, AMAZON.StopIntent, AMAZON.HelpIntent, etc.
   - Enable AudioPlayer interface
4. **Test in Alexa app:**
   - Routine trigger: `mango quartz`
   - Action: `ask mango quartz to play`

---

## Endpoints

### Stream Retrieval

```
GET /stream

Returns: MP3 stream (audio/mpeg, chunked transfer encoding)
Headers: Cache-Control: no-cache, Connection: keep-alive
Usage: mpv, VLC, Alexa, any HTTP audio player
```

### Alexa Skill Webhook

```
POST /alexa

Request: Alexa JSON request body
Response: Alexa JSON response (AudioPlayer directive or speech)
Handles: LaunchRequest, PlayIntent, StopIntent, HelpIntent, system callbacks
```

### Health Check

```
GET /health

Response: JSON status
{
  "status": "streaming",
  "restarts": 5,
  "clients": 2,
  "current_url": "https://...",
  "rate_limited": 0,
  "dropped_chunks": 0
}
```

---

## Monitoring & Troubleshooting

### Logs

```bash
# Follow service logs in real-time
journalctl -u zbproxy -f

# Last 100 lines with Alexa traffic
journalctl -u zbproxy -n 100 --no-pager | grep -i alexa

# Check for dropped frames
journalctl -u zbproxy -n 50 --no-pager | grep -i "dropped"
```

### Manual Stream Test

```bash
# Via mpv (should have zero underruns)
mpv "https://newstalk.ronz.link/stream"

# Via curl (shows raw MP3 data)
curl -o test.mp3 "https://newstalk.ronz.link/stream"
```

### Key Metrics to Monitor

- **ffmpeg restarts:** Should be zero for hours. Frequent restarts = DNS or source connectivity issue.
- **Dropped chunks:** Should always be 0. Non-zero = queue overflow (increase `CLIENT_QUEUE_MAX`).
- **Clients:** Monitor connections. Unusual spikes = client reconnect loop (check Alexa device logs).
- **Rate limited:** Should be 0. Non-zero = top-level CDN is blocking (try waiting or rotating User-Agent).

---

## Performance Tuning

### For Slow Networks

Increase client preroll:
```python
CLIENT_PREROLL_BYTES = 128000  # 8 seconds
CLIENT_PREROLL_TIMEOUT = 15.0
```

### For Bursty Input Sources

Increase queue depth or pacing delays:
```python
CLIENT_QUEUE_MAX = 5000
CHUNK_SIZE = 32768  # larger reads from ffmpeg
```

### For High-Latency CDNs

Reduce DoH cache TTL (refresh IPs more often):
```python
DOH_CACHE_TTL = 30.0  # was 120.0
```

---

## Technical Decisions

1. **Local CONNECT Proxy Instead of IP Substitution:**
   - IP substitution would require hardcoding; unstable across CDN rotations
   - Local proxy is transparent and handles all downstream URLs automatically
   - DoH provides a stable fallback when system DNS fails

2. **Media-Clock Pacing Instead of Fixed Delays:**
   - Fixed delays can cause jitter if packet sizes vary
   - Media-clock ties delays to actual audio duration
   - Self-regulating: if packets are small, delays are short; if large, delays are long

3. **Status Gate Instead of Timestamp Gate for Fallback:**
   - Timestamps are unreliable with HLS buffering
   - Status gate is binary and explicit: either streaming or not
   - Dead-man switch ensures very long stalls are still detected

4. **Large Queue + Non-Blocking Broadcast:**
   - Prevents one slow client stalling others
   - If queue fills (rare), we drop oldest frame (rarely seen in production)
   - Backpressure is gentle: ffmpeg slows down naturally if queues back up

---

## License

Internal use only.

---

## Contact & Support

For issues or improvements, check service logs first:
```bash
sudo systemctl status zbproxy
journalctl -u zbproxy -n 50 --no-pager
```

Then test stream independently:
```bash
mpv "https://newstalk.ronz.link/stream"
```

If stream is clean via mpv but Alexa has gaps, the issue is Alexa-specific (device cache, network path, or protocol state).
