import json
import os
from concurrent.futures.process import BrokenProcessPool

import numpy as np
import pretty_midi
import pytest

from melody_index import db as dbm
from melody_index.config import Paths
from melody_index.export import run as export
from melody_index.midi import (
    _named,
    analyze_file,
    catalog,
    distinct_transcriptions,
    extract,
    link,
    melody_score,
    skyline,
    track_features,
)
from melody_index.normalize import song_key


def _melody_notes(n=64, base=67):
    pattern = [0, 2, 4, 5, 7, 5, 4, 2]
    return [(i * 0.4, i * 0.4 + 0.35, base + pattern[i % 8]) for i in range(n)]


def _chord_notes(n=32):
    out = []
    for i in range(n):
        t = i * 0.8
        out += [(t, t + 0.8, 48), (t, t + 0.8, 52), (t, t + 0.8, 55)]
    return out


def test_features_separate_melody_from_chords():
    syl = np.array([n[0] for n in _melody_notes()][:40])
    mel = track_features(0, "Melody", 73, _melody_notes(), 30.0, syl)
    chords = track_features(1, "Strings", 48, _chord_notes(), 30.0, syl)
    assert mel.mono == 1.0 and chords.mono == 0.0
    assert mel.lyric_match == 1.0 and chords.lyric_match <= 0.5
    assert melody_score(mel) > melody_score(chords) + 3


def test_bass_and_name_penalties():
    bass = track_features(
        0, "Bass", 33, [(a, b, p - 36) for a, b, p in _melody_notes()], 30.0, np.zeros(0)
    )
    lead = track_features(1, "", 81, _melody_notes(), 30.0, np.zeros(0))
    assert melody_score(lead) > melody_score(bass)


def test_skyline_cuts_overlaps():
    line = skyline([(0.0, 1.0, 60), (0.0, 1.0, 64), (0.5, 1.0, 62)])
    assert [(n.pitch, n.onset_ms, n.dur_ms) for n in line] == [(64, 0, 500), (62, 500, 500)]


def test_analyze_file_picks_the_melody(tmp_path):
    pm = pretty_midi.PrettyMIDI(initial_tempo=120)
    chords = pretty_midi.Instrument(program=48, name="Strings")
    for s, e, p in _chord_notes(40):
        chords.notes.append(pretty_midi.Note(velocity=80, pitch=p, start=s, end=e))
    drums = pretty_midi.Instrument(program=0, is_drum=True, name="Drums")
    for i in range(64):
        drums.notes.append(
            pretty_midi.Note(velocity=80, pitch=36, start=i * 0.5, end=i * 0.5 + 0.1)
        )
    lead = pretty_midi.Instrument(program=65, name="Lead Vocal")
    for s, e, p in _melody_notes(48):
        lead.notes.append(pretty_midi.Note(velocity=90, pitch=p, start=s, end=e))
    # A rest of 2 s splits the line into two phrases.
    for s, e, p in _melody_notes(16):
        lead.notes.append(pretty_midi.Note(velocity=90, pitch=p - 2, start=s + 21.2, end=e + 21.2))
    pm.instruments += [chords, drums, lead]
    path = tmp_path / "song.mid"
    pm.write(str(path))
    res = analyze_file(str(path))
    assert res["status"] == "ok"
    assert res["tracks"][0]["name"] == "Lead Vocal"
    track0 = [p for p in res["phrases"] if p["track"] == 0]
    assert len(track0) == 2
    assert track0[0]["start_ms"] == 0 and track0[1]["start_ms"] == 21200
    assert track0[0]["notes"][1] == [69.0, 400, 350]


def test_analyze_file_rejects_garbage(tmp_path):
    p = tmp_path / "bad.mid"
    p.write_bytes(b"not a midi file")
    assert analyze_file(str(p))["status"] == "error"


def test_arpeggio_loses_to_stepwise_melody():
    arp_pattern = [56, 63, 70, 63, 72, 70, 63, 70]
    arp = [(i * 0.25, i * 0.25 + 0.24, arp_pattern[i % 8]) for i in range(240)]
    mel = [
        (1.0 + i * 0.5, 1.0 + i * 0.5 + 0.45, 67 + [0, 2, 4, 2, 0, -1, 0, 2][i % 8])
        for i in range(60)
    ]
    fa = track_features(0, "Muted Guitar", 28, arp, 60.0, np.zeros(0))
    fm = track_features(1, "", 73, mel, 60.0, np.zeros(0))
    assert fa.stepwise < 0.2 and fm.stepwise > 0.8
    assert melody_score(fm) > melody_score(fa) + 1


def _write_midi(path, base=60, seed=0, notes=64, velocity=90):
    """A random tune: another ``seed`` is another transcription, the rest only changes the file."""
    pm = pretty_midi.PrettyMIDI(initial_tempo=120)
    lead = pretty_midi.Instrument(program=65, name="Melody")
    rng = np.random.default_rng(seed)
    for i, p in enumerate((base + rng.integers(0, 12, 64))[:notes]):
        lead.notes.append(
            pretty_midi.Note(velocity=velocity, pitch=int(p), start=i * 0.5, end=i * 0.5 + 0.4)
        )
    pm.instruments.append(lead)
    path.parent.mkdir(parents=True, exist_ok=True)
    pm.write(str(path))


def test_lyrics_midi_names():
    md5 = "bd67d3a19a130ea750b8587ce9d309d8"
    assert _named(f"Never Understand --- Angra --- {md5}") == ("Angra", "Never Understand")
    assert _named("Never Understand --- Angra") == ("Angra", "Never Understand")
    assert _named(f"Dreams.2 --- The Cranberries --- {md5}") == ("The Cranberries", "Dreams")
    assert _named("A Very Long Title --- Aretha Franklin --- 5b00c37d53a4") == (
        "Aretha Franklin",
        "A Very Long Title",
    )
    assert _named("I'M Sure You'Ve Won --- D'Angelo") == ("D'Angelo", "I'm Sure You've Won")
    assert _named("LET'S GO --- Trick Daddy") == ("Trick Daddy", "LET'S GO")
    assert _named(f"Happiness --- Unknown --- {md5}") is None
    assert _named(f"  --- Unknown --- {md5}") is None
    assert _named("A Title Cut Off Before The Artist") is None


def test_copies_of_a_transcription_count_once(tmp_path):
    files = {
        "original": {},
        "saved_again": {"velocity": 60},
        "transposed": {"base": 65},
        "clip": {"notes": 44},
        "other": {"seed": 1},
    }
    for name, change in files.items():
        _write_midi(tmp_path / name, **change)
    (tmp_path / "broken").write_bytes(b"MThd nonsense")
    assert distinct_transcriptions([str(tmp_path / n) for n in list(files)[:4]]) == 1
    assert distinct_transcriptions([str(tmp_path / n) for n in [*files, "broken"]]) == 2


def _library(tmp_path, *files, songs=("Adele/Hello",)):
    """A build root with collection files (path, seed) and universe songs, catalogued and linked."""
    paths = Paths(tmp_path)
    for i, (path, seed) in enumerate(files):
        _write_midi(paths.lmd.parent / path, seed=seed, velocity=40 + i)
    conn = dbm.connect(paths.db)
    for i, song in enumerate(songs, 1):
        artist, title = song.split("/")
        conn.execute(
            "INSERT INTO songs(id, key, title, artist, score) VALUES (?, ?, ?, ?, 0.9)",
            (i, song_key(artist, title), title, artist),
        )
    return paths, conn


def test_named_collections_deepen_and_add_songs(tmp_path):
    paths, conn = _library(
        tmp_path,
        ("lmd/clean_midi/Kate Bush/Jig Of Life.mid", 1),
        ("lyrics_midi/Raw/A/Jig of Life --- Kate Bush --- 00.mid", 2),
        ("lyrics_midi/Raw/A/Hello --- Adele --- 01.mid", 3),
        # One transcription saved twice adds no song.
        ("lyrics_midi/Raw/A/Videotape --- Radiohead --- 02.mid", 4),
        ("lyrics_midi/Raw/B/Videotape.1 --- Radiohead --- 03.mid", 4),
        ("lyrics_midi/Raw/B/Hello --- Unknown --- 04.mid", 5),
    )
    # The same file twice is catalogued once.
    raw = paths.lyrics_midi / "Raw"
    (raw / "B" / "Hello --- Adele.mid").write_bytes(
        (raw / "A" / "Hello --- Adele --- 01.mid").read_bytes()
    )

    info = catalog(paths)
    assert (info["clean_files"], info["lyrics_midi_files"], info["distinct_md5"]) == (1, 4, 5)
    for _ in range(2):  # linking again changes nothing
        info = link(paths, workers=1)
        assert (info["songs_with_midi"], info["midi_only_songs"]) == (2, 1)
        assert info["songs_with_copies_only"] == 1
    songs = {r["key"]: r for r in conn.execute("SELECT * FROM songs WHERE in_universe=1")}
    assert set(songs) == {"adele::hello", "katebush::jigoflife"}
    assert songs["katebush::jigoflife"]["origin"] == "midi"

    assert extract(paths, workers=1)["ok"] == 3
    counts = conn.execute(
        "SELECT song_id, COUNT(*) AS n FROM midi_melody WHERE status='ok' GROUP BY song_id"
    )
    assert {r["song_id"]: r["n"] for r in counts} == {1: 1, songs["katebush::jigoflife"]["id"]: 2}


def test_a_trailing_number_belongs_to_the_title_only_if_nothing_else_fits(tmp_path):
    paths, conn = _library(
        tmp_path,
        ("lyrics_midi/Raw/Hello 2 --- Adele --- 00.mid", 1),
        ("lyrics_midi/Raw/Creep --- Radiohead --- 01.mid", 2),
        ("lyrics_midi/Raw/Creep  3 --- Radiohead --- 02.mid", 3),
        ("lyrics_midi/Raw/Route 66 --- Nat King Cole --- 03.mid", 4),
        ("lyrics_midi/Raw/Route 66 --- Nat King Cole --- 04.mid", 5),
        ("lyrics_midi/Raw/Summer Of 69 --- Bryan Adams --- 05.mid", 6),
    )
    conn.execute(
        "INSERT INTO songs(id, key, title, artist, score) VALUES"
        " (2, 'bryanadams::summerof69', 'Summer Of 69', 'Bryan Adams', 0.8)"
    )
    catalog(paths)
    link(paths, workers=1)
    linked = {r["path"].split(" --- ")[0]: r["key"] for r in conn.execute("SELECT * FROM midi_files")}
    assert linked == {
        "Raw/Hello 2": "adele::hello",
        "Raw/Creep": "radiohead::creep",
        "Raw/Creep  3": "radiohead::creep",
        "Raw/Route 66": "natkingcole::route66",
        "Raw/Summer Of 69": "bryanadams::summerof69",
    }
    added = conn.execute("SELECT title FROM songs WHERE origin='midi' ORDER BY title").fetchall()
    assert [r["title"] for r in added] == ["Creep", "Route 66"]


def test_a_killed_worker_leaves_the_other_files_for_the_next_run(tmp_path, monkeypatch):
    paths, conn = _library(tmp_path, ("lyrics_midi/Raw/Hello --- Adele --- 00.mid", 1))
    catalog(paths)
    link(paths, workers=1)
    with monkeypatch.context() as m:
        m.setattr("melody_index.midi.analyze_file", _die)
        with pytest.raises(BrokenProcessPool):
            extract(paths, workers=1)
    assert conn.execute("SELECT COUNT(*) FROM midi_melody").fetchone()[0] == 0
    assert extract(paths, workers=1)["ok"] == 1


def test_a_failed_link_keeps_the_added_songs(tmp_path, monkeypatch):
    paths, conn = _library(
        tmp_path,
        ("lyrics_midi/Raw/Creep --- Radiohead --- 00.mid", 1),
        ("lyrics_midi/Raw/Creep --- Radiohead --- 01.mid", 2),
    )
    catalog(paths)
    link(paths, workers=1)
    monkeypatch.setattr("melody_index.midi.distinct_transcriptions", _die)
    with pytest.raises(BrokenProcessPool):
        link(paths, workers=1)
    added = conn.execute("SELECT in_universe FROM songs WHERE origin='midi'").fetchall()
    assert [r["in_universe"] for r in added] == [1]


def _die(path):
    os._exit(1)


def test_an_added_song_known_under_another_spelling_is_left_out(tmp_path):
    paths, conn = _library(tmp_path, songs=("Frank Sinatra/My Way", "Sinatra/My Way", "Sinatra/Misty"))
    conn.execute("UPDATE songs SET origin='midi', score=0.95 WHERE id > 1")
    phrases = json.dumps([{"source": "preview", "start_ms": 0, "notes": [[60, 0, 300]]}])
    for song, deezer in ((1, 7), (2, 7), (3, 8)):
        conn.execute("INSERT INTO deezer(song_id, status, deezer_id) VALUES (?, 'ok', ?)", (song, deezer))
        conn.execute(
            "INSERT INTO preview_melody(song_id, status, phrases) VALUES (?, 'ok', ?)", (song, phrases)
        )
    paths.out.mkdir()
    export(paths, date="x")
    out = [json.loads(line) for line in (paths.out / "melody-songs-x.jsonl").read_text().splitlines()]
    assert sorted((r["artist"], r["title"]) for r in out) == [
        ("Frank Sinatra", "My Way"),
        ("Sinatra", "Misty"),
    ]
