"""
Instagram Live Stream Downloader
Usage: python insta_live_dl.py <MPD_URL>
"""
import sys, os, re, ssl, struct, shutil, subprocess, threading, time
import urllib.request
from queue import Queue

THREADS = 8
ctx = ssl.create_default_context()

def fetch(url, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    resp = urllib.request.urlopen(req, context=ctx, timeout=timeout)
    return resp.read()

def get_decode_time(data):
    for i in range(len(data) - 8):
        if data[i+4:i+8] == b"moof":
            for j in range(i+8, min(i+2000, len(data)-8)):
                if data[j+4:j+8] == b"tfdt":
                    ver = data[j+8]
                    if ver == 1 and j+20 <= len(data):
                        return struct.unpack_from(">Q", data, j+12)[0]
                    elif ver == 0 and j+16 <= len(data):
                        return struct.unpack_from(">I", data, j+12)[0]
    return None

def read_tfdt(path):
    with open(path, "rb") as f:
        data = f.read(4096)
    return get_decode_time(data)

def parse_mpd(mpd_text, mpd_url):
    """Extract BID, base CDN URL, end number, best video/audio track paths from MPD."""
    # Broadcast ID
    bid_match = re.search(r"/(\d{15,})", mpd_url)
    bid = bid_match.group(1) if bid_match else None
    if not bid:
        bid_match = re.search(r'loapStreamId="(\d+)"', mpd_text)
        bid = bid_match.group(1) if bid_match else None

    # Base CDN URL (everything before live-dash/)
    base_match = re.search(r'(https://[^"]+?)/live-dash/', mpd_url)
    cdn_base = base_match.group(1) if base_match else None

    # Parse all video Representations with width x height
    # Pattern: id="dash-lp-xxx-v" ... width="W" ... height="H"
    rep_pattern = re.compile(
        r'id="(dash-lp-[^"]*-v)"[^>]*width="(\d+)"[^>]*height="(\d+)"'
        r'|id="(dash-lp-[^"]*-v)"[^>]*height="(\d+)"[^>]*width="(\d+)"'
    )
    video_reps = {}  # track_id -> (width, height)
    for m in rep_pattern.finditer(mpd_text):
        if m.group(1):
            video_reps[m.group(1)] = (int(m.group(2)), int(m.group(3)))
        else:
            video_reps[m.group(4)] = (int(m.group(6)), int(m.group(5)))

    # Pick video track with highest resolution (w * h)
    best_video_id = None
    best_pixels = 0
    for track_id, (w, h) in video_reps.items():
        pixels = w * h
        if pixels > best_pixels:
            best_pixels = pixels
            best_video_id = track_id

    # FBPredictedMedia paths and end number
    pred_matches = re.findall(r'FBPredictedMedia="\.\./ID/([^"]+)\$Number\$([^"]*)"', mpd_text)
    end_matches = re.findall(r'FBPredictedMediaEndNumber="(\d+)"', mpd_text)
    end_number = max(int(x) for x in end_matches) if end_matches else None

    track_paths = {}
    for path, suffix in pred_matches:
        path = path.strip("/")
        for known in list(video_reps.keys()) + ["hd-a", "lp-hd-a"]:
            if known in path:
                track_paths[known] = path

    video_path = track_paths.get(best_video_id) if best_video_id else None
    # Fallback: any video path if best not found in FBPredictedMedia
    if not video_path and best_video_id:
        video_path = f"{best_video_id}/{bid}_0"
    audio_path = track_paths.get("hd-a") or track_paths.get("lp-hd-a")

    # Init URLs
    init_v_url = init_a_url = None
    init_matches = re.findall(r'initialization="\.\./([^"]+init[^"]+)"', mpd_text)
    for m in init_matches:
        if best_video_id and best_video_id in m and not init_v_url:
            init_v_url = f"{cdn_base}/live-dash/{m.split('?')[0]}"
        if "hd-a" in m and not init_a_url:
            init_a_url = f"{cdn_base}/live-dash/{m.split('?')[0]}"

    best_res = f"{video_reps[best_video_id][0]}x{video_reps[best_video_id][1]}" if best_video_id and best_video_id in video_reps else "不明"

    return {
        "bid": bid,
        "cdn_base": cdn_base,
        "video_path": video_path,
        "video_track_id": best_video_id,
        "video_resolution": best_res,
        "audio_path": audio_path,
        "end_number": end_number,
        "init_v_url": init_v_url,
        "init_a_url": init_a_url,
    }

def download_segments(cdn_base, bid, subpath, ext, out_dir, end_number):
    """Download segments n=1 upward until 30 consecutive 404s."""
    os.makedirs(out_dir, exist_ok=True)
    n_max = max((end_number or 0) + 50, 500)

    q = Queue()
    for n in range(1, n_max + 1):
        q.put(n)

    stats = {"ok": 0, "skip": 0, "err": 0, "done": 0, "last_ok": 0}
    lock = threading.Lock()
    stop_event = threading.Event()

    def worker():
        while not stop_event.is_set():
            try:
                n = q.get(timeout=1)
            except:
                break

            with lock:
                if stats["done"] > 30 and (stats["done"] - stats["last_ok"]) > 30:
                    stop_event.set()
                    q.task_done()
                    break

            url = f"{cdn_base}/live-dash/ID/{subpath}/{bid}_0-{n}{ext}?ms=m_C&sc_t=1&ccb=2-4"
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})

            for attempt in range(3):
                try:
                    resp = urllib.request.urlopen(req, context=ctx, timeout=30)
                    data = resp.read()
                    tfdt = get_decode_time(data)
                    if not tfdt:
                        break
                    fname = f"{bid}_0-{tfdt}{ext}"
                    path = os.path.join(out_dir, fname)
                    if not os.path.exists(path):
                        with open(path, "wb") as f:
                            f.write(data)
                        with lock:
                            stats["ok"] += 1
                            stats["last_ok"] = stats["done"]
                    else:
                        with lock:
                            stats["skip"] += 1
                            stats["last_ok"] = stats["done"]
                    break
                except urllib.error.HTTPError as e:
                    if e.code in (404, 410):
                        break
                    time.sleep(1)
                except Exception:
                    if attempt == 2:
                        with lock:
                            stats["err"] += 1
                    time.sleep(1)

            with lock:
                stats["done"] += 1
                if stats["done"] % 50 == 0:
                    pct = stats["done"] * 100 // n_max
                    print(f"    {stats['done']}/{n_max} ({pct}%)  new={stats['ok']}  skip={stats['skip']}", end="\r")

            q.task_done()

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(THREADS)]
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"    完了: new={stats['ok']}  skip={stats['skip']}  err={stats['err']}          ")
    return stats["ok"] + stats["skip"]

def dedup_segs(directory, ext, bid):
    """Deduplicate segments by actual tfdt decode time (within 500ms = same segment)."""
    entries = []
    for f in os.listdir(directory):
        if not f.endswith(ext) or f.startswith("init"):
            continue
        path = os.path.join(directory, f)
        actual = read_tfdt(path)
        if actual is not None:
            entries.append((actual, path))
    entries.sort()
    kept = {}
    prev = -999999
    removed = 0
    for t, path in entries:
        if t - prev < 500:
            removed += 1
            continue
        kept[t] = path
        prev = t
    if removed:
        print(f"    重複除去: {removed}件削除")
    return kept

def combine(segs_dict, init_path, out_path):
    with open(out_path, "wb") as fout:
        with open(init_path, "rb") as fin:
            shutil.copyfileobj(fin, fout)
        for t in sorted(segs_dict.keys()):
            with open(segs_dict[t], "rb") as fin:
                shutil.copyfileobj(fin, fout)

def main():
    if len(sys.argv) < 2:
        print("使い方: python insta_live_dl.py <MPD_URL>")
        sys.exit(1)

    mpd_url = sys.argv[1].strip()
    print(f"\n[1/5] MPDを取得中...")
    try:
        mpd_text = fetch(mpd_url).decode("utf-8")
    except Exception as e:
        print(f"エラー: MPDの取得に失敗しました: {e}")
        sys.exit(1)

    info = parse_mpd(mpd_text, mpd_url)
    bid = info["bid"]
    cdn_base = info["cdn_base"]

    if not bid or not cdn_base:
        print("エラー: MPDからBroadcast IDまたはCDN URLを取得できませんでした")
        sys.exit(1)

    print(f"    Broadcast ID : {bid}")
    print(f"    CDN          : {cdn_base[:60]}...")
    print(f"    映像トラック : {info['video_track_id']} ({info['video_resolution']})")
    print(f"    音声トラック : {info['audio_path']}")
    print(f"    終端番号(参考): {info['end_number']}")

    out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), bid)
    os.makedirs(out_dir, exist_ok=True)
    dl_v = os.path.join(out_dir, "v")
    dl_a = os.path.join(out_dir, "a")

    # Download init segments
    print(f"\n[2/5] initセグメントを取得中...")
    init_v_path = os.path.join(dl_v, "init.m4v")
    init_a_path = os.path.join(dl_a, "init.m4a")
    os.makedirs(dl_v, exist_ok=True)
    os.makedirs(dl_a, exist_ok=True)
    if info["init_v_url"]:
        try:
            with open(init_v_path, "wb") as f:
                f.write(fetch(info["init_v_url"]))
            print(f"    映像init: OK")
        except Exception as e:
            print(f"    映像init: エラー ({e})")
    if info["init_a_url"]:
        try:
            with open(init_a_path, "wb") as f:
                f.write(fetch(info["init_a_url"]))
            print(f"    音声init: OK")
        except Exception as e:
            print(f"    音声init: エラー ({e})")

    # Download segments
    print(f"\n[3/5] セグメントをダウンロード中...")
    print(f"  映像...")
    download_segments(cdn_base, bid, info["video_path"], ".m4v", dl_v, info["end_number"])
    print(f"  音声...")
    download_segments(cdn_base, bid, info["audio_path"], ".m4a", dl_a, info["end_number"])

    # Dedup and sort
    print(f"\n[4/5] セグメントを整理中...")
    segs_v = dedup_segs(dl_v, ".m4v", bid)
    segs_a = dedup_segs(dl_a, ".m4a", bid)
    if not segs_v:
        print("エラー: 映像セグメントが取得できませんでした（期限切れの可能性があります）")
        sys.exit(1)

    ts_v = sorted(segs_v.keys())
    dur = (ts_v[-1] - ts_v[0]) / 1000
    print(f"    映像: {len(segs_v)}セグメント  音声: {len(segs_a)}セグメント")
    print(f"    時間: {int(dur//60)}分{int(dur%60)}秒")

    gaps = [(ts_v[i], ts_v[i+1]) for i in range(len(ts_v)-1) if ts_v[i+1]-ts_v[i] > 4000]
    if gaps:
        print(f"    ギャップ: {len(gaps)}箇所")
        for a, b in gaps:
            print(f"      {a//1000}s → {b//1000}s ({(b-a)//1000}秒)")
    else:
        print(f"    ギャップ: なし")

    # Combine and mux
    print(f"\n[5/5] 動画を生成中...")
    tmp_v = os.path.join(out_dir, "_tmp_v.mp4")
    tmp_a = os.path.join(out_dir, "_tmp_a.mp4")
    combine(segs_v, init_v_path, tmp_v)
    combine(segs_a, init_a_path, tmp_a)

    final = os.path.join(os.path.dirname(os.path.abspath(__file__)), f"{bid}.mp4")
    cmd = ["ffmpeg", "-y", "-i", tmp_v, "-i", tmp_a, "-c", "copy",
           "-map", "0:v:0", "-map", "1:a:0", final]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if os.path.exists(final):
        size_mb = os.path.getsize(final) // 1024 // 1024
        print(f"\n完了: {final}")
        print(f"サイズ: {size_mb}MB  時間: {int(dur//60)}分{int(dur%60)}秒")
    else:
        print("エラー: 動画の生成に失敗しました")
        print(result.stderr[-500:])
        sys.exit(1)

    os.remove(tmp_v)
    os.remove(tmp_a)

if __name__ == "__main__":
    main()
