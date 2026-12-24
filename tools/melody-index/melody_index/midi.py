"""Stage 4: melody references from the Lakh MIDI Dataset and the Lyrics MIDI Dataset.

``catalog`` lists clean_midi (artist/title from the path), lmd_matched
(artist/title via the MSD track id) and the Lyrics MIDI Dataset (artist/title
from the file name), ``link`` attaches files to universe songs
by normalized key (and adds MIDI-only songs that several people transcribed),
``extract`` picks the melody track(s) and turns them into phrases.

Melody track recipe: karaoke lyric syllables aligned with note onsets, track
name, monophony, register, range, note rate, activity and General MIDI program;
the winner is made monophonic with a skyline and split at rests.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import signal
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from dataclasses import asdict, dataclass
from itertools import pairwise
from pathlib import Path
from typing import Any

import numpy as np

from . import db as dbm
from .config import Paths
from .normalize import match_keys, song_key, title_core
from .notes import Note, NoteParams, dedupe_phrases, phrases_from_notes

log = logging.getLogger("mfidx.midi")

POS_NAME_RE = re.compile(
    r"melod|vocal|voice|vox|lead|sing|canto|stimme|melodie|solo|tune|theme", re.I
)
NEG_NAME_RE = re.compile(
    r"bass|drum|perc|pad|chord|string|harm|backing|bvox|choir|rhythm|accomp|arp|kick|snare", re.I
)
DUP_SUFFIX_RE = re.compile(r"\.\d+$")
NUMBERED_RE = re.compile(r"\s+\d{1,2}$")  # "Title 2": another transcription, or a title like "Route 66"
CAPITAL_CONTRACTION_RE = re.compile(r"(?<=\w')(?:S|T|M|D|Ll|Re|Ve)\b")  # "Don'T"
NAMED_ORIGINS = ("clean", "lyrics_midi")  # artist and title given by people, not by audio matching
MIDI_ONLY_MIN_VERSIONS = 2  # distinct named transcriptions of a song outside the universe
SAME_TRANSCRIPTION = 0.8  # shared note patterns that make two files copies of one transcription
MATCHED_MIN_SCORE = 0.6  # lmd_matched alignment confidence needed to trust the MSD artist/title
MIDI_PRM = NoteParams(min_note_ms=40, phrase_gap_ms=400, min_phrase_notes=6, max_phrase_ms=20000)


def program_bonus(program: int) -> float:
    table = [
        (0, 7, 0.0),
        (8, 15, -0.3),
        (16, 23, -0.2),
        (24, 31, -0.3),
        (32, 39, -3.0),
        (40, 47, 0.3),
        (48, 51, -0.7),
        (52, 54, 1.0),
        (55, 55, -1.0),
        (56, 63, 0.4),
        (64, 71, 0.8),
        (72, 79, 0.8),
        (80, 87, 0.8),
        (88, 95, -1.5),
        (96, 103, -1.5),
        (104, 111, 0.0),
        (112, 119, -2.0),
        (120, 127, -3.0),
    ]
    for lo, hi, b in table:
        if lo <= program <= hi:
            return b
    return 0.0


@dataclass
class TrackFeatures:
    index: int
    name: str
    program: int
    n_notes: int
    mono: float
    median: float
    range: float
    nps: float
    active: float
    lyric_match: float
    lyric_n: int
    stepwise: float
    score: float = 0.0


def track_features(
    index: int,
    name: str,
    program: int,
    notes: list[tuple[float, float, int]],
    song_end: float,
    syllables: np.ndarray,
) -> TrackFeatures:
    """``notes``: (start_s, end_s, pitch)."""
    starts = np.array([n[0] for n in notes])
    ends = np.array([n[1] for n in notes])
    pitches = np.array([n[2] for n in notes], dtype=float)
    ev_t = np.concatenate([starts, ends])
    ev_d = np.concatenate([np.ones_like(starts), -np.ones_like(ends)])
    order = np.lexsort((ev_d, ev_t))  # ends before starts at equal times
    ev_t, ev_d = ev_t[order], ev_d[order]
    count = np.cumsum(ev_d)[:-1]
    span = np.diff(ev_t)
    sounding = float(span[count >= 1].sum())
    single = float(span[count == 1].sum())
    mono = single / sounding if sounding > 0 else 0.0
    # Melodies move mostly by step; arpeggios and riffs leap.
    line = pitches[np.argsort(starts, kind="stable")]
    steps = np.abs(np.diff(line))
    stepwise = float(np.mean(steps <= 2)) if steps.size else 0.0
    lyric_match = 0.0
    if syllables.size:
        on = np.sort(starts)
        pos = (
            np.clip(np.searchsorted(on, syllables), 1, len(on) - 1)
            if len(on) > 1
            else np.zeros(len(syllables), int)
        )
        near = np.minimum(
            np.abs(on[pos] - syllables), np.abs(on[np.maximum(pos - 1, 0)] - syllables)
        )
        lyric_match = float(np.mean(near <= 0.06))
    return TrackFeatures(
        index=index,
        name=name or "",
        program=int(program),
        n_notes=len(notes),
        mono=round(mono, 3),
        median=float(np.median(pitches)),
        range=float(np.percentile(pitches, 95) - np.percentile(pitches, 5)),
        nps=len(notes) / sounding if sounding > 0 else 0.0,
        active=sounding / song_end if song_end > 0 else 0.0,
        lyric_match=round(lyric_match, 3),
        lyric_n=int(syllables.size),
        stepwise=round(stepwise, 3),
    )


def melody_score(f: TrackFeatures) -> float:
    s = 0.0
    if f.lyric_n >= 20:
        s += 4.0 * f.lyric_match
    if POS_NAME_RE.search(f.name):
        s += 2.0
    if NEG_NAME_RE.search(f.name):
        s -= 3.0
    s += 1.0 if f.mono >= 0.8 else -5.0 * (0.8 - f.mono)
    s += 1.0 - min(2.5, abs(f.median - 67.0) / 8.0)
    s += 0.5 if f.range <= 24 else -0.5
    s += 0.5 if 1.0 <= f.nps <= 8.0 else -0.5
    s += max(-1.5, min(1.0, 3.0 * (f.stepwise - 0.45)))
    if f.active < 0.1:
        s -= 1.5
    elif f.active > 0.9:
        s -= 1.0
    else:
        s += 0.5 if 0.2 <= f.active <= 0.85 else -0.5
    s += program_bonus(f.program)
    s += 0.02 * (f.median - 60)
    return round(s, 3)


def skyline(notes: list[tuple[float, float, int]]) -> list[Note]:
    """Monophonic line: highest pitch at each onset, earlier notes cut at the next onset."""
    ns = sorted(notes, key=lambda n: (round(n[0], 3), -n[2]))
    out: list[list[float]] = []
    for start, end, pitch in ns:
        if out and abs(start - out[-1][0]) < 0.01:
            continue
        if out and out[-1][1] > start:
            out[-1][1] = start
        out.append([start, end, pitch])
    return [
        Note(float(p), int(round(s * 1000)), int(round((e - s) * 1000)))
        for s, e, p in out
        if e - s >= 0.03
    ]


def _syllable_times(pm) -> np.ndarray:
    times = [ly.time for ly in getattr(pm, "lyrics", [])]
    texts = [t for t in getattr(pm, "text_events", []) if not t.text.startswith("@")]
    if len(texts) > 20:
        times += [t.time for t in texts]
    return np.unique(np.round(np.array(times, dtype=float), 3)) if times else np.zeros(0)


class _Timeout(Exception):
    pass


def _alarm(signum, frame):  # noqa: ARG001
    raise _Timeout()


def analyze_file(path: str, timeout: int = 30) -> dict[str, Any]:
    """Melody phrases of one MIDI file (runs in a worker process)."""
    import pretty_midi

    signal.signal(signal.SIGALRM, _alarm)
    signal.alarm(timeout)
    try:
        pm = pretty_midi.PrettyMIDI(path)
        end = float(pm.get_end_time())
        if not 20.0 <= end <= 1500.0:
            return {"status": "skip", "error": f"duration {end:.0f}s"}
        syl = _syllable_times(pm)
        feats: list[TrackFeatures] = []
        notes_by_idx: dict[int, list[tuple[float, float, int]]] = {}
        for i, inst in enumerate(pm.instruments):
            if inst.is_drum or len(inst.notes) < 16:
                continue
            notes = [
                (float(n.start), float(n.end), int(n.pitch)) for n in inst.notes if n.end > n.start
            ]
            if len(notes) < 16:
                continue
            f = track_features(i, inst.name, inst.program, notes, end, syl)
            f.score = melody_score(f)
            feats.append(f)
            notes_by_idx[i] = notes
        if not feats:
            return {"status": "empty", "error": "no melodic tracks"}
        feats.sort(key=lambda f: f.score, reverse=True)
        chosen = [feats[0]]
        if len(feats) > 1 and feats[1].score >= feats[0].score - 0.75 and feats[1].score > 1.0:
            chosen.append(feats[1])
        phrases: list[dict[str, Any]] = []
        for rank, f in enumerate(chosen):
            line = skyline(notes_by_idx[f.index])
            for ph in dedupe_phrases(phrases_from_notes(line, MIDI_PRM)):
                d = ph.to_json("midi")
                d["track"] = rank
                phrases.append(d)
        return {
            "status": "ok" if phrases else "empty",
            "tracks": [asdict(f) for f in chosen],
            "candidates": len(feats),
            "phrases": phrases,
            "confidence": chosen[0].score,
        }
    except _Timeout:
        return {"status": "error", "error": "timeout"}
    except Exception as e:  # noqa: BLE001 - malformed MIDI files are common in Lakh
        return {"status": "error", "error": f"{type(e).__name__}: {e}"[:200]}
    finally:
        signal.alarm(0)


# --------------------------------------------------------------------------- catalog


def _md5(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def _named(stem: str) -> tuple[str, str] | None:
    """(artist, title) of a Lyrics MIDI Dataset file name, "Title --- Artist[ --- hash]".

    None for the many files whose title or artist the dataset does not know. The hash is
    neither the file's MD5 nor always complete (long names are cut off).
    """
    parts = [p.strip() for p in stem.split(" --- ")]
    if len(parts) > 2:
        parts.pop()
    if len(parts) < 2:
        return None
    artist = parts.pop()
    title = DUP_SUFFIX_RE.sub("", " --- ".join(parts))
    if not title or not artist or artist.casefold() == "unknown":
        return None
    if not title.isupper():
        title = CAPITAL_CONTRACTION_RE.sub(lambda m: m.group().lower(), title)
    return artist, title


def _file(paths: Paths, row: Any) -> str:
    return str((paths.lyrics_midi if row["origin"] == "lyrics_midi" else paths.lmd) / row["path"])


def _workers(workers: int | None) -> int:
    return workers or max(1, (os.cpu_count() or 4) - 4)


def catalog(paths: Paths) -> dict[str, Any]:
    conn = dbm.connect(paths.db)
    lmd = paths.lmd
    rows: dict[str, tuple] = {}
    clean = lmd / "clean_midi"
    n_clean = 0
    if clean.is_dir():
        for artist_dir in sorted(p for p in clean.iterdir() if p.is_dir()):
            for f in sorted(artist_dir.glob("*.mid")):
                title = DUP_SUFFIX_RE.sub("", f.stem)
                md5 = _md5(f)
                rows[md5] = (
                    md5,
                    str(f.relative_to(lmd)),
                    "clean",
                    artist_dir.name,
                    title,
                    None,
                    None,
                )
                n_clean += 1
    matched = lmd / "lmd_matched"
    n_matched = 0
    if matched.is_dir():
        tracks: dict[str, tuple[str, str]] = {}
        with open(lmd / "unique_tracks.txt", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                parts = line.rstrip("\n").split("<SEP>")
                if len(parts) == 4:
                    tracks[parts[0]] = (parts[2], parts[3])
        scores = json.loads((lmd / "match_scores.json").read_text())
        for f in matched.rglob("*.mid"):
            msd, md5 = f.parent.name, f.stem
            if msd not in tracks:
                continue
            score = float((scores.get(msd) or {}).get(md5, 0.0))
            prev = rows.get(md5)
            if prev is not None and (prev[2] == "clean" or (prev[6] or 0) >= score):
                continue
            artist, title = tracks[msd]
            rows[md5] = (md5, str(f.relative_to(lmd)), "matched", artist, title, msd, score)
            n_matched += 1
    n_lyrics = 0
    for f in sorted(paths.lyrics_midi.rglob("*.mid")):
        name = _named(f.stem)
        if name is None:
            continue
        md5 = _md5(f)
        # The archive holds many files several times and shares some with Lakh.
        prev = rows.get(md5)
        if prev is not None and (prev[2] != "matched" or prev[6] >= MATCHED_MIN_SCORE):
            continue
        path = str(f.relative_to(paths.lyrics_midi))
        rows[md5] = (md5, path, "lyrics_midi", *name, None, None)
        n_lyrics += 1
    with dbm.Tx(conn):
        conn.executemany(
            "INSERT INTO midi_files(md5, path, origin, artist, title, msd_id, match_score) VALUES (?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(md5) DO UPDATE SET path=excluded.path, origin=excluded.origin, artist=excluded.artist,"
            " title=excluded.title, msd_id=excluded.msd_id, match_score=excluded.match_score",
            list(rows.values()),
        )
    info = {
        "clean_files": n_clean,
        "matched_files": n_matched,
        "lyrics_midi_files": n_lyrics,
        "distinct_md5": len(rows),
    }
    log.info("midi catalog: %s", info)
    return info


def _note_patterns(path: str) -> set[int]:
    """Runs of four (interval, time step) pairs in every melodic line of a file."""
    import mido

    midi = mido.MidiFile(path, clip=True)
    lines: dict[tuple[int, int], dict[int, int]] = defaultdict(dict)
    for i, track in enumerate(midi.tracks):
        tick = 0
        for msg in track:
            tick += msg.time
            if msg.type == "note_on" and msg.velocity and msg.channel != 9:
                line = lines[i, msg.channel]
                at = round(tick * 24 / midi.ticks_per_beat)
                line[at] = max(msg.note, line.get(at, 0))
    out: set[int] = set()
    for line in lines.values():
        notes = sorted(line.items())
        steps = [(b[1] - a[1], min(b[0] - a[0], 96)) for a, b in pairwise(notes)]
        out.update(hash(tuple(steps[i : i + 4])) for i in range(len(steps) - 3))
    return out


def distinct_transcriptions(files: list[str], timeout: int = 30) -> int:
    """How many files are transcriptions of their own (runs in a worker process).

    The collections hold many transcriptions several times: saved again with other bytes,
    transposed or cut to a clip. Such copies count once, unreadable files not at all.
    """
    signal.signal(signal.SIGALRM, _alarm)
    kept: list[set[int]] = []
    for f in files:
        signal.alarm(timeout)
        try:
            new = _note_patterns(f)
        except Exception:  # noqa: BLE001 - malformed files are common, see analyze_file
            continue
        finally:
            signal.alarm(0)
        if new and all(len(new & k) < SAME_TRANSCRIPTION * min(len(new), len(k)) for k in kept):
            kept.append(new)
    return len(kept)


def link(paths: Paths, workers: int | None = None) -> dict[str, Any]:
    """Attach MIDI files to universe songs; add MIDI-only songs that were transcribed
    several times in the named sources (a popularity proxy that, unlike lmd_matched,
    does not depend on automatic audio matching)."""
    conn = dbm.connect(paths.db)
    index: dict[tuple[str, str, str], tuple[float, int]] = {}
    for r in conn.execute(
        "SELECT id, title, artist, aliases, score FROM songs WHERE in_universe=1 AND origin!='midi'"
    ):
        pairs = [(r["artist"], r["title"])] + [
            tuple(a) for a in json.loads(r["aliases"] or "[]") if len(a) == 2
        ]
        for artist, title in pairs:
            for k in match_keys(artist, title):
                if k not in index or index[k][0] < r["score"]:
                    index[k] = (r["score"], r["id"])
    files = conn.execute(
        "SELECT md5, path, artist, title, origin, match_score FROM midi_files ORDER BY md5"
    ).fetchall()
    keys = {song_key(f["artist"], f["title"]) for f in files if f["artist"] and f["title"]}

    def hits_of(artist: str, title: str) -> list[tuple[float, int]]:
        hits = [index[k] for k in match_keys(artist, title) if k in index]
        words = artist.split()
        if not hits and len(words) == 2:
            # Files often name people "Surname Firstname" ("Jackson Michael").
            swapped = match_keys(f"{words[1]} {words[0]}", title)
            hits = [index[k] for k in swapped if k in index]
        return hits

    linked: list[tuple[str, int]] = []
    unlinked: dict[str, list[Any]] = defaultdict(list)
    for f in files:
        if not f["artist"] or not f["title"]:
            continue
        if f["origin"] == "matched" and (f["match_score"] or 0.0) < MATCHED_MIN_SCORE:
            continue
        hits = hits_of(f["artist"], f["title"])
        key = song_key(f["artist"], f["title"])
        plain = NUMBERED_RE.sub("", f["title"])
        if not hits and plain != f["title"]:
            hits = hits_of(f["artist"], plain)
            if song_key(f["artist"], plain) in keys:
                key = song_key(f["artist"], plain)
        if hits:
            linked.append((f["md5"], max(hits)[1]))
        else:
            unlinked[key].append(f)

    groups = {}
    for key, members in unlinked.items():
        named = [m for m in members if m["origin"] in NAMED_ORIGINS]
        if (
            len(named) >= MIDI_ONLY_MIN_VERSIONS
            and not key.startswith("::")
            and not key.endswith("::")
        ):
            groups[key] = (named, members)
    # clean_midi numbers the versions of a song itself; the other collection needs a look inside.
    mixed = [k for k, (named, _) in groups.items() if any(m["origin"] != "clean" for m in named)]
    with ProcessPoolExecutor(max_workers=_workers(workers)) as pool:
        batches = [[_file(paths, m) for m in groups[k][0]] for k in mixed]
        distinct = dict(
            zip(mixed, pool.map(distinct_transcriptions, batches, chunksize=8), strict=True)
        )
    midi_only = {}
    for key, (named, members) in groups.items():
        clean = sum(m["origin"] == "clean" for m in named)
        versions = max(clean, distinct.get(key, 0))
        if versions >= MIDI_ONLY_MIN_VERSIONS:
            midi_only[key] = (versions, named, members)
    with dbm.Tx(conn):
        conn.execute("UPDATE songs SET in_universe=0 WHERE origin='midi'")
        for key, (versions, named, members) in midi_only.items():
            # The spelling most files agree on, without version words.
            names = Counter((m["artist"], title_core(m["title"])) for m in named)
            names = {n: c for n, c in names.items() if song_key(*n) == key} or names
            artist, title = max(names, key=names.__getitem__)
            score = 0.25 * min(1.0, versions / 6.0)
            conn.execute(
                "INSERT INTO songs(key, title, artist, year, score, popularity, signals, aliases, origin, in_universe)"
                " VALUES (?, ?, ?, NULL, ?, 0, ?, ?, 'midi', 1) ON CONFLICT(key) DO UPDATE SET in_universe=1,"
                " score=MAX(songs.score, excluded.score)",
                (
                    key,
                    title,
                    artist,
                    score,
                    json.dumps({"midi_versions": versions}),
                    json.dumps(
                        sorted({(m["artist"], m["title"]) for m in members})[:12],
                        ensure_ascii=False,
                    ),
                ),
            )
            sid = conn.execute("SELECT id FROM songs WHERE key=?", (key,)).fetchone()["id"]
            linked.extend((m["md5"], sid) for m in members)
        conn.execute("UPDATE midi_files SET key=NULL")
        conn.executemany(
            "UPDATE midi_files SET key=(SELECT key FROM songs WHERE id=?) WHERE md5=?",
            [(sid, md5) for md5, sid in linked],
        )
        conn.execute("UPDATE midi_melody SET song_id=NULL")
        conn.executemany(
            "UPDATE midi_melody SET song_id=? WHERE md5=?", [(sid, md5) for md5, sid in linked]
        )
    info = {
        "files": len(files),
        "linked_files": len(linked),
        "songs_with_midi": len({s for _, s in linked}),
        "midi_only_songs": len(midi_only),
        "songs_with_copies_only": len(groups) - len(midi_only),
    }
    log.info("midi link: %s", info)
    return info


def extract(paths: Paths, workers: int | None = None, limit: int | None = None) -> dict[str, Any]:
    conn = dbm.connect(paths.db)
    dbm.stage_started(conn, "midi")
    rows = conn.execute(
        "SELECT f.md5, f.path, f.origin, s.id AS song_id FROM midi_files f JOIN songs s ON s.key=f.key"
        " LEFT JOIN midi_melody m ON m.md5=f.md5 WHERE m.md5 IS NULL ORDER BY s.score DESC"
        + (" LIMIT ?" if limit else ""),
        ((limit,) if limit else ()),
    ).fetchall()
    t0 = time.time()
    done = ok = 0
    buffer: list[tuple] = []

    def flush() -> None:
        nonlocal buffer
        if buffer:
            with dbm.Tx(conn):
                conn.executemany(
                    "INSERT OR REPLACE INTO midi_melody(md5, song_id, status, tracks, phrases, n_phrases, n_notes,"
                    " confidence, error, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    buffer,
                )
            buffer = []

    with ProcessPoolExecutor(max_workers=_workers(workers)) as pool:
        futs = {pool.submit(analyze_file, _file(paths, r)): r for r in rows}
        for fut in as_completed(futs):
            r = futs.pop(fut)
            try:
                res = fut.result()
            except BrokenProcessPool:
                # A killed worker takes the pool with it. The files left are not broken:
                # stop here, so that the next run goes on with them.
                flush()
                raise
            except Exception as e:  # noqa: BLE001 - a crashed worker should not stop the stage
                res = {"status": "error", "error": f"{type(e).__name__}: {e}"[:200]}
            phrases = res.get("phrases") or []
            buffer.append(
                (
                    r["md5"],
                    r["song_id"],
                    res["status"],
                    json.dumps(res.get("tracks") or []),
                    json.dumps(phrases, separators=(",", ":")),
                    len(phrases),
                    sum(len(p["notes"]) for p in phrases),
                    res.get("confidence"),
                    res.get("error"),
                    time.time(),
                )
            )
            done += 1
            ok += res["status"] == "ok"
            if len(buffer) >= 200:
                flush()
            if done % 1000 == 0:
                log.info(
                    "midi extract: %d/%d (%d ok), %.0f files/min",
                    done,
                    len(rows),
                    ok,
                    done / (time.time() - t0) * 60,
                )
    flush()
    info = {"files": done, "ok": ok, "seconds": round(time.time() - t0, 1)}
    if not limit:
        dbm.stage_finished(conn, "midi", info)
    log.info("midi extract finished: %s", info)
    return info
