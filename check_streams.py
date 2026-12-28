#!/usr/bin/env python3
"""Batch-verify IPTV streams with per-host rate limiting, source refresh, and independent reserves."""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import glob
import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.request
from dataclasses import asdict, dataclass
from urllib.parse import urlparse

RADIO_KEYWORDS = ("радіо", "радио", "radio", "fm", "тіса", "мелодія", "львівська хвиля")

REMOTE_SOURCES = (
    ("avto-full.m3u", "https://raw.githubusercontent.com/slava-67/TV/refs/heads/IPTV/avto-full.m3u"),
    ("avto-iptv-tva.m3u", "https://tva.org.ua/ip/sam/avto-iptv-tva.m3u"),
    ("iptv-org-ru.m3u", "https://iptv-org.github.io/iptv/countries/ru.m3u"),
)

HOMOGLYPHS = str.maketrans("aceikmopxABCEHKMOPTX", "асеікморхАВСЕНКМОРТХ")


class HostRateLimiter:
    """Limit concurrent connections and request cadence per hostname to avoid 403 bans."""

    def __init__(self, max_per_host: int = 2, min_delay_s: float = 1.0) -> None:
        self.max_per_host = max(1, max_per_host)
        self.min_delay_s = max(0.0, min_delay_s)
        self._lock = threading.Lock()
        self._sems: dict[str, threading.Semaphore] = {}
        self._next_at: dict[str, float] = {}

    @contextlib.contextmanager
    def acquire(self, url: str):
        host = (urlparse(url).hostname or "_unknown").lower()
        with self._lock:
            sem = self._sems.setdefault(host, threading.Semaphore(self.max_per_host))
        sem.acquire()
        try:
            if self.min_delay_s > 0:
                with self._lock:
                    now = time.monotonic()
                    wait_s = max(0.0, self._next_at.get(host, 0.0) - now)
                    self._next_at[host] = max(now, self._next_at.get(host, 0.0)) + self.min_delay_s
                if wait_s > 0:
                    time.sleep(wait_s)
            yield
        finally:
            sem.release()


def find_binary(name: str) -> str:
    """Locate ffmpeg or ffprobe in PATH or WinGet Gyan.FFmpeg package."""
    found = shutil.which(name)
    if found:
        return found
    local_app = os.environ.get("LOCALAPPDATA", "")
    if local_app:
        pattern = os.path.join(
            local_app, "Microsoft", "WinGet", "Packages", "Gyan.FFmpeg*", "**", f"{name}.exe"
        )
        matches = glob.glob(pattern, recursive=True)
        if matches:
            return matches[0]
    raise FileNotFoundError(f"{name} binary not found in PATH or WinGet packages")


def norm_name(name: str, loose: bool = False) -> str:
    """Normalize channel name for cross-playlist matching."""
    s = name.lower().translate(HOMOGLYPHS)
    if loose:
        s = re.sub(r"\([^)]*\)", "", s)
        s = re.sub(r"\b(hd|sd|fhd|uhd|4k|iptv\*?org\*?ua|телеканал|резерв\s*\d*)\b", "", s)
    return re.sub(r"[^a-zа-яёіїєґ0-9]+", "", s)


def parse_m3u(path: pathlib.Path) -> list[dict]:
    """Parse #EXTINF entries and their stream URLs from an M3U file."""
    lines = path.read_text("utf-8", errors="ignore").splitlines()
    entries = []
    for i, line in enumerate(lines):
        if not line.startswith("#EXTINF:"):
            continue
        title = line.rsplit(",", 1)[-1].strip()
        group_m = re.search(r'group-title="([^"]*)"', line)
        group = group_m.group(1) if group_m else ""
        for j in range(i + 1, min(i + 6, len(lines))):
            u = lines[j].strip()
            if u.startswith(("http://", "https://")):
                entries.append({"extinf": line, "title": title, "group": group, "url": u})
                break
    return entries


def is_cdn_url(url: str) -> bool:
    """Heuristic check whether a stream URL uses a CDN/edge domain."""
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = parsed.path.lower()
    cdn_markers = (
        "cdn", "edge", "hls.gd", "catcast", "prosto.tv", "uspeh", "wallantis",
        "mediavitrina", "antik.sk", "00x00.es", "ntv.ru",
        "tvmtm.online", "teleport.cc", "radioroks.ua", "melodiafm.ua",
        "nasheradio.ua", "luxnet.ua", "uplink.kz", "bonus-tv.ru",
        "91.205.196.18", "bl.rutube.ru", "nashnet.tv", "ipnet.ua",
        "beltelecom.by", "medonecdn.net", "vod.tuva.ru",
    )
    return any(m in host or m in path for m in cdn_markers)


def resolve_redirect(url: str, limiter: HostRateLimiter | None = None, timeout: float = 5.0) -> str:
    """Follow HTTP redirects cheaply to capture the direct edge URL."""
    ctx = limiter.acquire(url) if limiter else contextlib.nullcontext()
    with ctx:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Lavf/61.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.geturl()
        except Exception:
            return url


def fetch_remote_sources(dest_dir: pathlib.Path) -> list[pathlib.Path]:
    """Download fresh upstream playlists into dest_dir."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    saved: list[pathlib.Path] = []
    for filename, url in REMOTE_SOURCES:
        out = dest_dir / filename
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                out.write_bytes(resp.read(15_000_000))
            saved.append(out)
            print(f"Fetched source: {filename} ({out.stat().st_size} bytes)", flush=True)
        except Exception as exc:
            print(f"Warn: failed to fetch {url}: {exc}", flush=True)
    return saved


@dataclass
class CheckResult:
    channel_key: str
    channel_name: str
    url: str
    final_url: str
    is_cdn: bool
    sources: list[str]
    stage: str
    ok: bool
    reason: str
    has_video: bool = False
    has_audio: bool = False
    resolution: str = ""
    langs: list[str] | None = None
    out_time_s: float = 0.0
    wall_s: float = 0.0
    startup_s: float = 0.0
    max_stall_s: float = 0.0
    speed_ratio: float = 0.0
    max_volume_db: float | None = None
    mean_volume_db: float | None = None


def probe_candidate(
    ffprobe_bin: str, item: dict, limiter: HostRateLimiter | None = None, *, check_language: bool = True
) -> tuple[bool, str, bool, bool, str, list[str]]:
    """Verify stream reachability, video/audio presence, and audio language tags via ffprobe."""
    url = item["url"]
    is_radio = any(k in item["channel_name"].lower() for k in RADIO_KEYWORDS)
    cmd = [
        ffprobe_bin,
        "-v", "error",
        "-rw_timeout", "8000000",
        "-show_entries", "stream=codec_type,codec_name,width,height,sample_rate,channels:stream_tags=language",
        "-of", "json",
        url,
    ]
    ctx = limiter.acquire(url) if limiter else contextlib.nullcontext()
    with ctx:
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=14, encoding="utf-8", errors="replace")
        except subprocess.TimeoutExpired:
            return False, "ffprobe timeout (>14s)", False, False, "", []
    if proc.returncode != 0:
        err = (proc.stderr or "").strip().splitlines()
        return False, f"ffprobe failed: {err[-1] if err else proc.returncode}", False, False, "", []
    try:
        data = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError:
        return False, "invalid ffprobe json", False, False, "", []
    streams = data.get("streams", [])
    v_streams = [s for s in streams if s.get("codec_type") == "video"]
    a_streams = [s for s in streams if s.get("codec_type") == "audio"]
    has_video = len(v_streams) > 0
    has_audio = len(a_streams) > 0
    res = ""
    if v_streams:
        w, h = v_streams[0].get("width"), v_streams[0].get("height")
        if w and h:
            res = f"{w}x{h}"
    langs = [(s.get("tags") or {}).get("language", "?").lower() for s in a_streams]
    if not has_audio:
        return False, "no audio stream", has_video, False, res, langs
    if not is_radio and not has_video:
        return False, "no video stream", False, has_audio, res, langs
    if check_language and not is_radio and all(l in ("eng", "en", "pol", "pl", "ron", "ro", "deu", "de") for l in langs):
        return False, f"non-russian audio {langs}", has_video, has_audio, res, langs
    return True, "ok", has_video, has_audio, res, langs


def verify_duration(
    ffmpeg_bin: str,
    item: dict,
    duration: int,
    ffprobe_meta: tuple[bool, bool, str, list[str]],
    limiter: HostRateLimiter | None = None,
) -> CheckResult:
    """Stream for `duration` seconds, checking real-time speed, stalls, and decoded audio volume."""
    has_video, has_audio, res, langs = ffprobe_meta
    url = item["url"]
    final_url = resolve_redirect(url, limiter=limiter)
    cdn_flag = is_cdn_url(url) or is_cdn_url(final_url)

    cmd = [
        ffmpeg_bin,
        "-hide_banner",
        "-nostats",
        "-loglevel", "info",
        "-rw_timeout", "10000000",
        "-i", url,
        "-t", str(duration),
        "-map", "0:v:0?",
        "-map", "0:a?",
        "-c:v", "copy",
        "-c:a", "pcm_s16le",
        "-af", "volumedetect",
        "-progress", "pipe:1",
        "-f", "null",
        "-",
    ]

    ctx = limiter.acquire(url) if limiter else contextlib.nullcontext()
    with ctx:
        t0 = time.monotonic()
        first_media_t: float | None = None
        last_progress_t = t0
        last_out_us = 0
        max_stall = 0.0
        out_us = 0

        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        timed_out = False

        def _on_timeout() -> None:
            nonlocal timed_out
            timed_out = True
            try:
                proc.kill()
            except OSError:
                pass

        stderr_chunks: list[str] = []

        def _drain_stderr() -> None:
            assert proc.stderr is not None
            stderr_chunks.append(proc.stderr.read())

        err_thread = threading.Thread(target=_drain_stderr, daemon=True)
        err_thread.start()
        timer = threading.Timer(duration + 22.0, _on_timeout)
        timer.start()

        try:
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                now = time.monotonic()
                line = raw_line.strip()
                if line.startswith("out_time_us="):
                    try:
                        val = int(line.split("=", 1)[1])
                    except ValueError:
                        continue
                    if val > 0 and first_media_t is None:
                        first_media_t = now
                        last_progress_t = now
                    if val > last_out_us:
                        gap = now - last_progress_t
                        if first_media_t is not None and gap > max_stall:
                            max_stall = gap
                        last_progress_t = now
                        last_out_us = val
                        out_us = val
            proc.wait(timeout=5)
        except Exception as exc:
            try:
                proc.kill()
            except OSError:
                pass
            timer.cancel()
            err_thread.join(timeout=2)
            return CheckResult(
                item["channel_key"], item["channel_name"], url, final_url, cdn_flag,
                item["sources"], "play", False, f"exception: {exc}",
                has_video, has_audio, res, langs,
            )
        finally:
            timer.cancel()
            err_thread.join(timeout=2)

    stderr_text = "".join(stderr_chunks)
    if timed_out:
        now = time.monotonic()
        return CheckResult(
            item["channel_key"], item["channel_name"], url, final_url, cdn_flag,
            item["sources"], "play", False, f"wall timeout (>{duration + 22}s)",
            has_video, has_audio, res, langs, round(out_us / 1e6, 2), round(now - t0, 2),
            round((first_media_t - t0) if first_media_t else now - t0, 2), round(max_stall, 2),
        )

    wall_s = time.monotonic() - t0
    out_s = out_us / 1e6
    startup_s = (first_media_t - t0) if first_media_t else wall_s
    stream_wall = max(0.1, wall_s - startup_s)
    speed_ratio = out_s / stream_wall

    samples = [int(m) for m in re.findall(r"n_samples:\s*(\d+)", stderr_text)]
    mean_vols = [float(m) for m in re.findall(r"mean_volume:\s*(-?\d+(?:\.\d+)?)\s*dB", stderr_text)]
    max_vols = [float(m) for m in re.findall(r"max_volume:\s*(-?\d+(?:\.\d+)?)\s*dB", stderr_text)]
    best_samples = max(samples) if samples else 0
    best_max_vol = max(max_vols) if max_vols else None
    best_mean_vol = max(mean_vols) if mean_vols else None

    if proc.returncode != 0:
        reason = f"ffmpeg exit {proc.returncode}"
        ok = False
    elif out_s < duration * 0.90:
        reason = f"short stream ({out_s:.1f}s < {duration * 0.9:.0f}s)"
        ok = False
    elif wall_s > duration + 18.0 or speed_ratio < 0.85:
        reason = f"lagging/slow (wall={wall_s:.1f}s, ratio={speed_ratio:.2f}x)"
        ok = False
    elif max_stall > 12.0:
        reason = f"stalled ({max_stall:.1f}s freeze)"
        ok = False
    elif best_samples <= 0 or best_max_vol is None or best_max_vol <= -60.0:
        reason = f"silent/no decoded audio (samples={best_samples}, max_db={best_max_vol})"
        ok = False
    else:
        reason = "ok"
        ok = True

    return CheckResult(
        item["channel_key"], item["channel_name"], url, final_url, cdn_flag,
        item["sources"], "play", ok, reason,
        has_video, has_audio, res, langs, round(out_s, 2), round(wall_s, 2),
        round(startup_s, 2), round(max_stall, 2), round(speed_ratio, 2),
        best_max_vol, best_mean_vol,
    )


def collect_candidates(
    clean_path: pathlib.Path,
    playlist_files: list[pathlib.Path],
    scope: str = "broken,kinoplus",
    failed_entries: set[tuple[str, str]] | None = None,
    current_only: bool = False,
) -> list[dict]:
    """Collect unique candidate URLs for target channels in clean.m3u."""
    scopes = {s.strip().lower() for s in scope.split(",") if s.strip()}
    clean_entries = parse_m3u(clean_path)
    targets: dict[str, dict] = {}
    candidates: dict[tuple[str, str], dict] = {}

    banned = (
        "127.0.0.1:", "udp://", "porn", "cinerama.uz", "ngenix.net",
        "0c0bb8c458e3", "00x00.es", "live.uspeh.my", "185.76.10.53",
        "only4.tv", "tvdosug.net", "skygo.mn", "tom-dzherri.net",
        "prokazov.ottolok.net", "ottolok.net", "v3fjozxy.akciatv.ru",
        "amazzin.pw", "ott.server-iptv.live", "mhd128.iptv2022.com",
        "cdnua05.hls.tv", "141.95.55.143", "velestore.su",
        "smotret-televizor.sbs", "thestream.cyou", "ottiptvfilmtvgroup.zapto.org",
        "plinkspile-o.cc", "ottclub.xyz", "rostelekom.xyz", "dmi3y-tv.online",
        "ott.watch", "siauliairsavlt.org",
    )

    for e in clean_entries:
        in_broken = e["group"] == "[Не работает]"
        in_kp = e["group"] == "Кино+"
        if "all" in scopes or ("broken" in scopes and in_broken) or ("kinoplus" in scopes and in_kp):
            k = norm_name(e["title"])
            if failed_entries is not None and (k, e["url"]) not in failed_entries:
                continue
            targets[k] = {"key": k, "name": e["title"], "loose_key": norm_name(e["title"], loose=True)}
            if not current_only and any(b in e["url"].lower() for b in banned):
                continue
            candidates[(k, e["url"])] = {
                "channel_key": k,
                "channel_name": e["title"],
                "url": e["url"],
                "sources": ["clean.m3u(existing)"],
            }

    if current_only:
        return list(candidates.values())

    loose_to_keys: dict[str, list[str]] = {}
    for k, info in targets.items():
        lk = info["loose_key"]
        if lk:
            loose_to_keys.setdefault(lk, []).append(k)

    for f in playlist_files:
        if not f.exists() or f.resolve() == clean_path.resolve() or f.name.lower() in ("lazyiptv-тест.m3u", "avtox.m3u"):
            continue
        for e in parse_m3u(f):
            u = e["url"]
            path_low = urlparse(u).path.lower()
            low_u = u.lower()
            if any(b in low_u for b in banned) or path_low.endswith(".mp4"):
                continue
            k_exact = norm_name(e["title"])
            k_loose = norm_name(e["title"], loose=True)
            matched_keys: list[str] = []
            if k_exact in targets:
                matched_keys = [k_exact]
            elif k_loose in loose_to_keys:
                matched_keys = loose_to_keys[k_loose]
            for mk in matched_keys:
                ck = (mk, u)
                src = f"{f.parent.name}/{f.name}"
                if ck not in candidates:
                    candidates[ck] = {
                        "channel_key": mk,
                        "channel_name": targets[mk]["name"],
                        "url": u,
                        "sources": [src],
                    }
                elif src not in candidates[ck]["sources"]:
                    candidates[ck]["sources"].append(src)

    return list(candidates.values())


def infer_group(channel_name: str) -> str:
    """Map recovered channel into an existing clean.m3u category."""
    low = channel_name.lower()
    if any(w in low for w in ("fm", "радіо", "радио", "тіса", "romantic")):
        return "Музыка"
    if any(w in low for w in ("2+2", "оце", "репортер", "мтм", "стб", "перший автомобільний", "машина часу", "тб hd")) or low == "канал":
        return "Украина"
    if any(w in low for w in ("amedia", "viju", "start ", "наш кинопоказ", "киносат", "шокирующее", "остросюжетное", "хит hd", "блокбастер", "премиальное")):
        return "Кино+"
    return "Кино"


def res_pixels(res: str) -> int:
    """Convert 'WxH' string into pixel count for quality ranking."""
    m = re.match(r"^(\d+)x(\d+)$", res or "")
    return int(m.group(1)) * int(m.group(2)) if m else 0


def host_family(url: str) -> str:
    """Group edge IPs from 00x00.es together so reserves use an independent provider."""
    h = (urlparse(url).hostname or "").lower()
    if "00x00.es" in h or h in (
        "54.37.138.30", "146.59.93.251", "147.45.50.26", "85.234.100.185",
        "135.125.235.54", "51.77.58.55", "57.128.196.118", "57.128.183.163",
        "51.38.80.122", "94.103.0.157",
    ):
        return "00x00"
    return h


def apply_updates(clean_path: pathlib.Path, results: list[CheckResult]) -> list[str]:
    """Update dead/broken/non-CDN streams using direct final URLs and independent reserves."""
    by_key: dict[str, list[CheckResult]] = {}
    ok_by_url: dict[str, CheckResult] = {}
    for r in results:
        u_low = r.url.lower()
        if r.ok and not urlparse(u_low).path.endswith(".mp4") and "porn" not in u_low:
            by_key.setdefault(r.channel_key, []).append(r)
            ok_by_url[r.url] = r

    def rank_result(r: CheckResult, prefer_cdn: bool = True) -> tuple:
        langs = r.langs or []
        pure_rus = len(langs) > 0 and all(l in ("rus", "ru") for l in langs)
        no_eng = not any(l in ("eng", "en", "kaz", "ukr", "uk") for l in langs)
        return (
            1 if (prefer_cdn and (r.is_cdn or is_cdn_url(r.url) or is_cdn_url(r.final_url))) else 0,
            1 if pure_rus else (0.5 if no_eng else 0),
            res_pixels(r.resolution),
            1 if r.final_url.startswith("https://") else 0,
            -r.max_stall_s,
            r.speed_ratio,
            -r.startup_s,
        )

    def pick_best(key: str, exclude_family: str = "") -> CheckResult | None:
        pool = [r for r in by_key.get(key, []) if not exclude_family or host_family(r.final_url or r.url) != exclude_family]
        if not pool:
            return None
        return sorted(pool, key=rank_result, reverse=True)[0]

    lines = clean_path.read_text("utf-8").splitlines()
    out_lines: list[str] = []
    changes: list[str] = []
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("#EXTINF:") and i + 1 < len(lines) and lines[i + 1].startswith(("http://", "https://")):
            title = line.rsplit(",", 1)[-1].strip()
            base_title = re.sub(r"\s*\(Резерв(?:\s*\d+)?\)\s*$", "", title, flags=re.IGNORECASE).strip()
            is_reserve = base_title != title
            k = norm_name(base_title)
            group_m = re.search(r'group-title="([^"]*)"', line)
            group = group_m.group(1) if group_m else ""
            old_url = lines[i + 1].strip()

            if group == "[Не работает]":
                best = pick_best(k)
                if best:
                    chosen = best.final_url or best.url
                    new_group = infer_group(title)
                    out_lines.append(line.replace('group-title="[Не работает]"', f'group-title="{new_group}"'))
                    out_lines.append(chosen)
                    changes.append(f"RECOVERED [{new_group}] {title} -> {chosen}")
                    i += 2
                    continue
            elif is_reserve:
                # Keep reserve on an independent host family from the main channel
                main_best = pick_best(k)
                main_fam = host_family(main_best.final_url or main_best.url) if main_best else ""
                cur_ok = old_url in ok_by_url
                if not cur_ok or (main_fam and host_family(old_url) == main_fam):
                    alt = pick_best(k, exclude_family=main_fam)
                    if alt:
                        chosen = alt.final_url or alt.url
                        if chosen != old_url:
                            out_lines.append(line)
                            out_lines.append(chosen)
                            changes.append(f"RESERVE [{group}] {title} -> {chosen}")
                            i += 2
                            continue
            else:
                cur_ok = old_url in ok_by_url
                best = pick_best(k)
                if best and (not cur_ok or (not is_cdn_url(old_url) and host_family(old_url) != "00x00" and best.is_cdn)):
                    chosen = best.final_url or best.url
                    if chosen != old_url:
                        out_lines.append(line)
                        out_lines.append(chosen)
                        changes.append(f"UPDATED [{group}] {title} -> {chosen}")
                        i += 2
                        continue
        out_lines.append(line)
        i += 1

    clean_path.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
    return changes


def run_self_test() -> None:
    """Assert core parsing, normalization, rate limiting, and reserve independence helpers."""
    assert norm_name("Сiмейнi Мелодрами+") == norm_name("Сімейні Мелодрами+")
    assert norm_name("Кино ТВ HD", loose=True) == "кинотв"
    assert is_cdn_url("http://s2.00x00.es/10179/index.m3u8?token=x")
    assert is_cdn_url("http://91.205.196.18:8000/play/a02j")
    assert is_cdn_url("https://stream.tvmtm.online/hls/live.m3u8")
    assert host_family("http://54.37.138.30:80/10104/index.m3u8") == "00x00"
    assert host_family("http://tv.ttk.mx:9182") == "tv.ttk.mx"
    assert infer_group("2+2") == "Украина"
    assert infer_group("Мелодія FM - Romantic HD") == "Музыка"
    assert infer_group("Amedia Hit HD") == "Кино+"
    assert res_pixels("1920x1080") == 2073600

    with tempfile.TemporaryDirectory() as tmp:
        playlist = pathlib.Path(tmp) / "clean.m3u"
        playlist.write_text("#EXTM3U\n#EXTINF:-1,Test\nhttps://example.com/a\n", encoding="utf-8")
        assert collect_candidates(playlist, [], "all", set()) == []
        assert len(collect_candidates(playlist, [], "all", {(norm_name("Test"), "https://example.com/a")})) == 1

        playlist.write_text("#EXTM3U\n#EXTINF:-1,Test\nhttps://example.com/ngenix.net\n", encoding="utf-8")
        assert not collect_candidates(playlist, [], "all")
        assert len(collect_candidates(playlist, [], "all", current_only=True)) == 1
        playlist.write_text("#EXTM3U\n#EXTINF:-1,Card\nhttp://prokazov.ottolok.net/iptv/x/1/index.m3u8\n", encoding="utf-8")
        assert not collect_candidates(playlist, [], "all")
        playlist.write_text("#EXTM3U\n#EXTINF:-1,Dead\nhttps://as01.plinkspile-o.cc/122/index.m3u8?token=x\n", encoding="utf-8")
        assert not collect_candidates(playlist, [], "all")
        playlist.write_text("#EXTM3U\n#EXTINF:-1,KeyErr\nhttp://ott.watch/stream/PBU2IRPDLW/349.m3u8\n", encoding="utf-8")
        assert not collect_candidates(playlist, [], "all")

    limiter = HostRateLimiter(max_per_host=1, min_delay_s=0.15)
    t0 = time.monotonic()
    with limiter.acquire("http://example.com/1"):
        pass
    with limiter.acquire("http://example.com/2"):
        pass
    assert time.monotonic() - t0 >= 0.12
    print("self-test passed")


def main() -> int:
    parser = argparse.ArgumentParser(description="Batch-check IPTV streams with per-host rate limiting.")
    parser.add_argument("--clean", default="clean.m3u")
    parser.add_argument("--playlists-dir", action="append", default=[])
    parser.add_argument("--refresh-sources", action="store_true", help="Fetch latest avto-full, tva, and iptv-org playlists")
    parser.add_argument("--scope", default="broken,kinoplus", help="Comma-separated: broken, kinoplus, all")
    parser.add_argument("--current-only", action="store_true", help="Audit every current URL in scope, without fetching alternatives")
    parser.add_argument("--failed-from", type=pathlib.Path, help="Check only failed entries from a prior JSON report")
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--probe-workers", type=int, default=16)
    parser.add_argument("--play-workers", type=int, default=12)
    parser.add_argument("--per-host-concurrency", type=int, default=2)
    parser.add_argument("--per-host-delay", type=float, default=1.0)
    parser.add_argument("--report", default="")
    parser.add_argument("--apply-from", default="", help="Apply updates from existing JSON report without re-probing")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    clean_path = pathlib.Path(args.clean)
    if args.apply_from:
        raw = json.loads(pathlib.Path(args.apply_from).read_text("utf-8"))
        results = [CheckResult(**row) for row in raw]
        changes = apply_updates(clean_path, results)
        print(f"Applied {len(changes)} updates to {clean_path} from {args.apply_from}:", flush=True)
        for ch in changes:
            print(f"  {ch}", flush=True)
        return 0

    ffprobe_bin = find_binary("ffprobe")
    ffmpeg_bin = find_binary("ffmpeg")
    limiter = HostRateLimiter(max_per_host=args.per_host_concurrency, min_delay_s=args.per_host_delay)

    playlist_files: list[pathlib.Path] = []
    for d_str in args.playlists_dir:
        d = pathlib.Path(d_str)
        if d.exists():
            playlist_files.extend(sorted(d.glob("*.m3u")))

    with tempfile.TemporaryDirectory() as tmp_dir:
        if args.refresh_sources and not args.current_only:
            playlist_files.extend(fetch_remote_sources(pathlib.Path(tmp_dir)))

        failed_entries = None
        if args.failed_from:
            prior_results = json.loads(args.failed_from.read_text("utf-8"))
            failed_entries = {(row["channel_key"], row["url"]) for row in prior_results if not row["ok"]}
        candidates = collect_candidates(
            clean_path, playlist_files, scope=args.scope,
            failed_entries=failed_entries, current_only=args.current_only,
        )
        print(f"Candidates collected: {len(candidates)} (per_host={args.per_host_concurrency}, delay={args.per_host_delay}s)", flush=True)

        t_start = time.monotonic()
        probed_ok: list[tuple[dict, tuple[bool, bool, str, list[str]]]] = []
        results: list[CheckResult] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.probe_workers) as ex:
            fut_map = {
                ex.submit(probe_candidate, ffprobe_bin, c, limiter, check_language=not args.current_only): c
                for c in candidates
            }
            for idx, fut in enumerate(concurrent.futures.as_completed(fut_map), 1):
                c = fut_map[fut]
                ok, reason, has_v, has_a, res, langs = fut.result()
                if ok:
                    probed_ok.append((c, (has_v, has_a, res, langs)))
                else:
                    results.append(CheckResult(
                        c["channel_key"], c["channel_name"], c["url"], c["url"], is_cdn_url(c["url"]),
                        c["sources"], "probe", False, reason, has_v, has_a, res, langs,
                    ))
                if idx % 25 == 0 or idx == len(candidates):
                    print(f"Probe progress: {idx}/{len(candidates)} (alive={len(probed_ok)})", flush=True)

        print(f"Stage 1 done in {time.monotonic() - t_start:.1f}s: {len(probed_ok)}/{len(candidates)} alive. Starting {args.duration}s checks...", flush=True)

        t_play = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.play_workers) as ex:
            fut_map = {ex.submit(verify_duration, ffmpeg_bin, c, args.duration, meta, limiter): c for c, meta in probed_ok}
            for idx, fut in enumerate(concurrent.futures.as_completed(fut_map), 1):
                r = fut.result()
                results.append(r)
                status = "PASS" if r.ok else "FAIL"
                print(
                    f"[{idx}/{len(probed_ok)}] {status} | {r.channel_name} | cdn={r.is_cdn} | "
                    f"out={r.out_time_s}s wall={r.wall_s}s stall={r.max_stall_s}s vol={r.max_volume_db}dB | {r.reason} | {r.url}",
                    flush=True,
                )
        print(f"Stage 2 done in {time.monotonic() - t_play:.1f}s", flush=True)

    if args.report:
        report_path = pathlib.Path(args.report)
        report_path.write_text(
            json.dumps([asdict(r) for r in results], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"Saved report: {report_path}", flush=True)

    if args.apply:
        changes = apply_updates(clean_path, results)
        print(f"Applied {len(changes)} updates to {clean_path}:", flush=True)
        for ch in changes:
            print(f"  {ch}", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
