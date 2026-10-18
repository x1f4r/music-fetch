//! Reference index and offset voting.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

use super::hash::{Landmark, Peak, landmarks};

/// Width of an offset bucket in frames (32 ms). Votes in the bucket and its two
/// neighbours count together, so small timing jitter and a residual speed
/// error of ±0.25 % over 30 s stay in one alignment.
const OFFSET_BUCKET: f32 = 4.0;

/// How query peaks map into reference coordinates: reference time = query time
/// × `time`, reference frequency = query frequency / `freq`. Vinyl-style speed
/// changes have `time == freq`; key-locked tempo changes have `freq == 1`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Warp {
    pub time: f32,
    pub freq: f32,
}

impl Warp {
    pub const IDENTITY: Warp = Warp { time: 1.0, freq: 1.0 };

    /// Speed of the query relative to the reference minus one (0.04 = 4 % faster).
    pub fn speed_change(&self) -> f32 {
        self.time - 1.0
    }

    /// True for a tempo change with the pitch kept (key lock).
    pub fn is_key_locked(&self) -> bool {
        (self.freq - 1.0).abs() < 1e-6 && (self.time - 1.0).abs() > 1e-6
    }
}

/// The identity, then vinyl-style and key-locked warps from `1 − max_change`
/// to `1 + max_change` in steps of `step`, nearest to 1 first.
pub fn warps(max_change: f32, step: f32) -> Vec<Warp> {
    let mut out = vec![Warp::IDENTITY];
    if step <= 0.0 || max_change <= 0.0 {
        return out;
    }
    let steps = (max_change / step).round() as i32;
    for k in 1..=steps {
        for sign in [1.0f32, -1.0] {
            let factor = 1.0 + sign * k as f32 * step;
            out.push(Warp { time: factor, freq: factor });
            out.push(Warp { time: factor, freq: 1.0 });
        }
    }
    out
}

/// Thresholds for accepting a match.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MatchOptions {
    /// Fewest aligned hashes.
    pub min_aligned: u32,
    /// The match must beat the best other reference by this factor.
    pub min_lead: f32,
    /// The match must beat the expected chance alignment by this factor.
    pub min_over_noise: f32,
    /// Smallest share of the reference's hashes that must align. Chance
    /// alignments (shared drum samples, repeated bars) stay far below it.
    pub min_coverage: f32,
}

impl Default for MatchOptions {
    fn default() -> Self {
        Self { min_aligned: 20, min_lead: 1.5, min_over_noise: 10.0, min_coverage: 0.012 }
    }
}

/// Best alignment of one reference inside a query.
#[derive(Debug, Clone, PartialEq)]
pub struct Match {
    /// Reference id returned by [`Index::add`].
    pub reference: usize,
    /// Aligned hashes.
    pub score: u32,
    /// Best score of any other reference.
    pub other: u32,
    /// Aligned hashes expected by chance at one offset.
    pub noise: f32,
    pub warp: Warp,
    /// Query frame where reference frame 0 sits.
    pub offset_frames: f32,
    /// First and last query frames whose hashes aligned.
    pub span: (u32, u32),
    /// Share of the reference's hashes that aligned.
    pub coverage: f32,
}

impl Match {
    /// Clear match: enough aligned hashes and a lead over other references and chance.
    pub fn is_confident(&self, options: &MatchOptions) -> bool {
        self.score >= options.min_aligned
            && self.score as f32 >= options.min_lead * self.other as f32
            && self.score as f32 >= options.min_over_noise * self.noise.max(1.0)
            && self.coverage >= options.min_coverage
    }

    /// Query time (in frames) for a reference time (in frames).
    pub fn query_frame(&self, reference_frame: f32) -> f32 {
        reference_frame / self.warp.time + self.offset_frames
    }
}

struct Reference {
    frames: u32,
    hashes: usize,
}

/// Hasher for landmark hashes (`u32` keys): a multiply and a shift instead of
/// SipHash, which dominated searches; deterministic.
#[derive(Default, Clone, Copy)]
pub(super) struct LandmarkHasher(u64);

impl Hasher for LandmarkHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u32(b as u32);
        }
    }

    fn write_u32(&mut self, n: u32) {
        let h = (self.0 ^ n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        self.0 = h ^ (h >> 29);
    }
}

pub(super) type Postings = HashMap<u32, Vec<(u32, f32)>, BuildHasherDefault<LandmarkHasher>>;

/// Hash index over a few reference recordings (catalog previews, mix excerpts).
#[derive(Default)]
pub struct Index {
    postings: Postings,
    references: Vec<Reference>,
}

impl Index {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a reference; returns its id.
    pub fn add(&mut self, peaks: &[Peak]) -> usize {
        let id = self.references.len();
        let mut marks = Vec::new();
        landmarks(peaks, 1.0, 1.0, &mut marks);
        for mark in &marks {
            self.postings.entry(mark.hash).or_default().push((id as u32, mark.t));
        }
        self.references.push(Reference { frames: peaks.last().map(|p| p.frame + 1).unwrap_or(0), hashes: marks.len() });
        id
    }

    pub fn len(&self) -> usize {
        self.references.len()
    }

    pub fn is_empty(&self) -> bool {
        self.references.is_empty()
    }

    /// Number of hashes a reference contributed.
    pub fn reference_hashes(&self, reference: usize) -> usize {
        self.references.get(reference).map_or(0, |r| r.hashes)
    }

    /// Best alignment per reference over all `warps`, best first. References
    /// without any vote are left out.
    pub fn search(&self, query: &[Peak], warps: &[Warp]) -> Vec<Match> {
        if self.references.is_empty() || query.is_empty() || warps.is_empty() {
            return Vec::new();
        }
        let query_frames = query.last().map(|p| p.frame + 1).unwrap_or(0) as f32;
        // Votes per (reference, offset bucket) in one table: each reference owns
        // a run of slots wide enough for every offset this query can produce,
        // with an empty slot on either side so that neighbouring buckets never
        // reach into another reference. Common hashes (sustained notes, drum
        // loops) cast millions of votes per search; a hash map per vote was
        // the bulk of the mix pipeline's processor time.
        let longest = warps.iter().map(|w| w.time).fold(1.0f32, f32::max);
        let below = (query_frames * longest / OFFSET_BUCKET).ceil() as i64 + 2;
        let mut first_slot = Vec::with_capacity(self.references.len());
        let mut width = Vec::with_capacity(self.references.len());
        let mut slots = 0usize;
        for info in &self.references {
            let w = below + (info.frames as f32 / OFFSET_BUCKET).ceil() as i64 + 3;
            first_slot.push(slots + 1);
            width.push(w);
            slots += w as usize + 2;
        }
        let mut votes = vec![0u32; slots];
        // First and last query time (reference frames) voting in a slot, valid
        // where the slot has votes.
        let mut first_t = vec![0f32; slots];
        let mut last_t = vec![0f32; slots];
        let mut touched: Vec<(usize, u32)> = Vec::new();
        // Best (score, bucket, warp index, total votes, span) per reference.
        type Best = (u32, i32, usize, u32, (u32, u32));
        let mut best: Vec<Option<Best>> = vec![None; self.references.len()];
        let mut totals = vec![0u32; self.references.len()];
        let mut marks: Vec<Landmark> = Vec::new();
        for (w, warp) in warps.iter().enumerate() {
            landmarks(query, warp.time, warp.freq, &mut marks);
            totals.iter_mut().for_each(|t| *t = 0);
            for mark in &marks {
                let Some(list) = self.postings.get(&mark.hash) else { continue };
                for &(reference, t) in list {
                    let r = reference as usize;
                    let bucket = ((t - mark.t) / OFFSET_BUCKET).floor() as i32;
                    let pos = bucket as i64 + below;
                    if pos < 0 || pos >= width[r] {
                        continue;
                    }
                    let slot = first_slot[r] + pos as usize;
                    if votes[slot] == 0 {
                        touched.push((slot, reference));
                        first_t[slot] = mark.t;
                        last_t[slot] = mark.t;
                    } else {
                        first_t[slot] = first_t[slot].min(mark.t);
                        last_t[slot] = last_t[slot].max(mark.t);
                    }
                    votes[slot] += 1;
                    totals[r] += 1;
                }
            }
            for &(slot, reference) in &touched {
                let r = reference as usize;
                let score = votes[slot - 1] + votes[slot] + votes[slot + 1];
                if best[r].is_some_and(|(s, ..)| score <= s) {
                    continue;
                }
                let mut lo = f32::MAX;
                let mut hi = f32::MIN;
                for k in slot - 1..=slot + 1 {
                    if votes[k] > 0 {
                        lo = lo.min(first_t[k]);
                        hi = hi.max(last_t[k]);
                    }
                }
                let span = ((lo / warp.time) as u32, (hi / warp.time).ceil() as u32);
                let bucket = (slot - first_slot[r]) as i64 - below;
                best[r] = Some((score, bucket as i32, w, totals[r], span));
            }
            for &(slot, _) in &touched {
                votes[slot] = 0;
            }
            touched.clear();
        }

        let mut out: Vec<Match> = Vec::new();
        for (reference, found) in best.iter().enumerate() {
            let Some((score, bucket, w, total, span)) = *found else { continue };
            let warp = warps[w];
            let info = &self.references[reference];
            // Chance alignment: the other votes spread over every possible offset.
            let offsets = ((info.frames as f32 + query_frames * warp.time) / OFFSET_BUCKET).max(1.0);
            let noise = 3.0 * total.saturating_sub(score) as f32 / offsets;
            let offset_ref = bucket as f32 * OFFSET_BUCKET + OFFSET_BUCKET / 2.0;
            out.push(Match {
                reference,
                score,
                other: 0,
                noise,
                warp,
                // Reference frame 0 sits where query time × warp = −offset.
                offset_frames: -offset_ref / warp.time,
                span,
                coverage: score as f32 / info.hashes.max(1) as f32,
            });
        }
        out.sort_by_key(|m| std::cmp::Reverse(m.score));
        let scores: Vec<u32> = out.iter().map(|m| m.score).collect();
        for (i, m) in out.iter_mut().enumerate() {
            m.other = scores.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, s)| *s).max().unwrap_or(0);
        }
        out
    }
}
