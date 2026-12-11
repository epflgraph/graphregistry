//! This crate turns grouped sparse object-concept scores into exact cosine,
//! weighted Jaccard, or Tanimoto similarities without depending on a database,
//! network, filesystem, or Python-side data model. PyO3 provides the narrow
//! Python boundary, while the numeric pipeline assigns compact object and
//! concept indices, powers and optionally IDF-weights the scores, builds an
//! inverted index, and evaluates each requested source.
//!
//! Rayon workers own reusable dense accumulators rather than allocating a dense
//! row for every source. Sparse postings identify only targets that share a
//! concept, dense arrays collect their numerators and distinct overlap counts,
//! and a touched-target list restores every accumulator to zero before the next
//! source reuses it. Candidate filtering, directed top-N selection, and tuple
//! construction all happen in that worker. Interactive progress uses Indicatif;
//! nohup-friendly progress serializes actual completion milestones with one shared
//! per-run mutex. Neither reporting mode requires process-global mutable state.

use chrono::Local;
use indicatif::{ProgressBar, ProgressStyle};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use rayon::prelude::*;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::Instant;

mod sqlite;

/// The Python result keeps the original identifiers alongside the selected
/// metric's numerator, the complete-vector L2 norms and weight sums, the exact
/// shared-concept count, and the final similarity.
pub(crate) type ScoredPair = (String, String, f64, u32, f64, f64, f64, f64, f64);

/// The three alternatives share sparse preparation and candidate generation.
/// Parsing the metric once keeps string handling outside every scoring loop.
#[derive(Clone, Copy)]
pub(crate) enum SimilarityMetric {
    Cosine,
    WeightedJaccard,
    Tanimoto,
}

impl SimilarityMetric {
    pub(crate) fn parse(metric: &str) -> PyResult<Self> {
        match metric {
            "cosine" => Ok(Self::Cosine),
            "weighted_jaccard" | "weighted-jaccard" => Ok(Self::WeightedJaccard),
            "tanimoto" => Ok(Self::Tanimoto),
            _ => Err(PyErr::new::<PyValueError, _>(format!(
                "unknown metric `{metric}`; supported metrics are `cosine`, `weighted_jaccard`, and `tanimoto`"
            ))),
        }
    }
}

/// Progress defaults to the established interactive Indicatif bar. The alternative
/// writes real cumulative completion milestones for redirected logs, never guesses
/// future percentages and never uses terminal redraw control sequences.
#[derive(Clone, Copy)]
pub(crate) enum ProgressMode {
    Bar,
    Lines,
}

impl ProgressMode {
    pub(crate) fn parse(progress_mode: &str) -> PyResult<Self> {
        match progress_mode {
            "bar" => Ok(Self::Bar),
            "lines" => Ok(Self::Lines),
            _ => Err(PyErr::new::<PyValueError, _>(format!(
                "unknown progress_mode `{progress_mode}`; supported modes are `bar` and `lines`"
            ))),
        }
    }
}

/// A prepared object owns its weighted sparse vector and precomputed
/// complete-vector summaries. Its concept indices are sorted so accumulation
/// order is independent of hash-map iteration and remains reproducible for a
/// fixed payload.
struct PreparedObject {
    id: String,
    weighted_concepts: Vec<(usize, f64)>,
    norm: f64,
    weight_sum: f64,
}

/// Preparation is shared by all Rayon workers through immutable references.
/// Postings connect each compact concept to every object carrying that concept;
/// the lookup also lets source validation report unknown identifiers before any
/// parallel scoring starts.
struct PreparedInput {
    objects: Vec<PreparedObject>,
    postings: Vec<Vec<(usize, f64)>>,
    object_indices: HashMap<String, usize>,
}

/// Candidates remain numeric until their final ordering is known. This keeps
/// selection cheap and defers cloning object IDs to the tuples actually returned.
struct Candidate {
    target_index: usize,
    raw_numerator: f64,
    shared_count: u32,
    similarity: f64,
}

/// Preparation validates the payload before converting it into compact numeric
/// vectors. Scores must be finite and nonnegative, and alpha must be finite and
/// positive so every powered weight is meaningful. Repeating an object ID or a
/// concept within one object is rejected rather than silently merging values;
/// consequently, document frequencies are exact and each posting visited for a
/// source concept contributes exactly one distinct shared concept. Zero scores
/// are retained as listed concepts even though their numeric contribution is
/// zero.
///
/// Concept vectors are sorted by compact index. When requested, IDF uses the
/// complete payload's group count and per-concept document frequency before any
/// final vectors are built. All complete-vector L2 norms and weight sums are
/// computed before postings are built in object-index order. Overflow in a
/// derived weight, norm, or sum is reported instead of reaching Python.
fn prepare_input(
    payload: Vec<(String, Vec<(String, f64)>)>,
    alpha: f64,
    use_idf: bool,
) -> PyResult<PreparedInput> {
    let object_count = payload.len();
    let mut objects = Vec::with_capacity(object_count);
    let mut object_indices = HashMap::with_capacity(object_count);
    let mut concept_indices: HashMap<String, usize> = HashMap::new();

    // Each outer group becomes exactly one object. In particular, duplicate
    // groups are not concatenated because that would hide ambiguous ownership
    // of object IDs and could manufacture additional shared-concept counts.
    for (object_id, raw_concepts) in payload {
        if object_indices.contains_key(&object_id) {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "duplicate object ID `{object_id}`"
            )));
        }

        let object_index = objects.len();
        let mut seen_concepts = HashSet::with_capacity(raw_concepts.len());
        let mut weighted_concepts = Vec::with_capacity(raw_concepts.len());

        // Compact concept IDs are assigned on first appearance. Validation
        // precedes insertion into the object vector, and duplicate detection is
        // per object so different objects may legitimately share the concept.
        for (concept_id, score) in raw_concepts {
            if !score.is_finite() {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "object `{object_id}`, concept `{concept_id}`: score must be finite, got {score}"
                )));
            }
            if score < 0.0 {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "object `{object_id}`, concept `{concept_id}`: score must be nonnegative, got {score}"
                )));
            }

            let concept_index = match concept_indices.get(&concept_id) {
                Some(&index) => index,
                None => {
                    let index = concept_indices.len();
                    concept_indices.insert(concept_id.clone(), index);
                    index
                }
            };
            if !seen_concepts.insert(concept_index) {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "duplicate object-concept entry for object `{object_id}` and concept `{concept_id}`"
                )));
            }

            let weight = score.powf(alpha);
            if !weight.is_finite() {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "object `{object_id}`, concept `{concept_id}`: score^alpha is not finite"
                )));
            }
            weighted_concepts.push((concept_index, weight));
        }

        weighted_concepts.sort_unstable_by_key(|&(concept_index, _)| concept_index);
        object_indices.insert(object_id.clone(), object_index);
        objects.push(PreparedObject {
            id: object_id,
            weighted_concepts,
            norm: 0.0,
            weight_sum: 0.0,
        });
    }

    // Each validated object contributes at most one document to a concept's
    // frequency. Including empty object groups in N keeps IDF tied to the full
    // payload rather than only to nonempty vectors.
    let mut document_frequencies = vec![0_usize; concept_indices.len()];
    for object in &objects {
        for &(concept_index, _) in &object.weighted_concepts {
            document_frequencies[concept_index] += 1;
        }
    }
    let idf_by_concept = use_idf.then(|| {
        document_frequencies
            .iter()
            .map(|&document_frequency| {
                ((object_count as f64 + 1.0) / (document_frequency as f64 + 1.0)).ln()
            })
            .collect::<Vec<f64>>()
    });

    // Finalize every vector before constructing postings. The default path
    // leaves each score^alpha value untouched; the IDF path multiplies it by the
    // compact concept's precomputed factor.
    for object in &mut objects {
        if let Some(idf_by_concept) = &idf_by_concept {
            for (concept_index, weight) in &mut object.weighted_concepts {
                *weight *= idf_by_concept[*concept_index];
                if !weight.is_finite() {
                    return Err(PyErr::new::<PyValueError, _>(format!(
                        "object `{}`: IDF-adjusted weight is not finite",
                        object.id
                    )));
                }
            }
        }

        object.norm = object
            .weighted_concepts
            .iter()
            .map(|&(_, weight)| weight * weight)
            .sum::<f64>()
            .sqrt();
        if !object.norm.is_finite() {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "object `{}`: powered vector norm is not finite",
                object.id
            )));
        }
        object.weight_sum = object
            .weighted_concepts
            .iter()
            .map(|&(_, weight)| weight)
            .sum::<f64>();
        if !object.weight_sum.is_finite() {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "object `{}`: weighted vector sum is not finite",
                object.id
            )));
        }
    }

    // Building postings only after all objects are prepared leaves the parallel
    // phase completely read-only. Zero-weight concepts remain in the postings,
    // allowing explicitly listed shared concepts to count even when their
    // numeric contribution is zero.
    let mut postings = vec![Vec::new(); concept_indices.len()];
    for (object_index, object) in objects.iter().enumerate() {
        for &(concept_index, weight) in &object.weighted_concepts {
            postings[concept_index].push((object_index, weight));
        }
    }

    Ok(PreparedInput {
        objects,
        postings,
        object_indices,
    })
}

/// Source resolution distinguishes the two output modes. `None` selects every
/// prepared object in input order, while an explicit list selects only those
/// sources and preserves its first-occurrence order. Every requested ID must
/// exist; duplicate requests are coalesced so they cannot duplicate result rows.
fn resolve_sources(
    source_ids: Option<&[String]>,
    object_indices: &HashMap<String, usize>,
    object_count: usize,
) -> PyResult<Vec<usize>> {
    let Some(requested_ids) = source_ids else {
        return Ok((0..object_count).collect());
    };

    let mut sources = Vec::with_capacity(requested_ids.len());
    let mut seen = HashSet::with_capacity(requested_ids.len());
    for source_id in requested_ids {
        let Some(&source_index) = object_indices.get(source_id) else {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "unknown source object ID `{source_id}`"
            )));
        };
        if seen.insert(source_index) {
            sources.push(source_index);
        }
    }
    Ok(sources)
}

/// Match an actual encoded object type, including its delimiter and length, so
/// types sharing text fragments cannot enter a native filtered posting stream.
fn opaque_id_has_type(object_id: &str, object_type: &str) -> bool {
    let Some((length_text, remainder)) = object_id.split_once(':') else {
        return false;
    };
    length_text.parse::<usize>().ok() == Some(object_type.chars().count())
        && remainder.starts_with(object_type)
        && remainder.as_bytes().get(object_type.len()) == Some(&b':')
}

/// Best-first ordering is total and deterministic: larger similarities come
/// first, ties use the original target ID in ascending lexical order, and IDs
/// are unique within a source because duplicate object groups were rejected.
/// `total_cmp` is safe here and avoids silently treating an unexpected NaN as a
/// tie, although normal validated inputs produce finite similarities.
fn compare_candidates(left: &Candidate, right: &Candidate, objects: &[PreparedObject]) -> Ordering {
    right.similarity.total_cmp(&left.similarity).then_with(|| {
        objects[left.target_index]
            .id
            .cmp(&objects[right.target_index].id)
    })
}

/// A prepared scoring run owns the immutable target index, ordered source indices,
/// and all candidate-selection policy. Full calls and incremental iterators use this
/// same core, so batching cannot change metrics, tie order, top-N, or canonical pairs.
struct PreparedScoring {
    input: PreparedInput,
    sources: Vec<usize>,
    metric: SimilarityMetric,
    min_shared_concepts: u32,
    min_similarity: f64,
    top_n: Option<usize>,
    canonical_pairs_only: bool,
    target_object_type: Option<String>,
}

impl PreparedScoring {
    /// Validate and prepare the complete payload once. Preparation does not bound
    /// target-index memory; batching later limits result rows and per-source work.
    fn new(
        objects: Vec<(String, Vec<(String, f64)>)>,
        source_ids: Option<Vec<String>>,
        alpha: f64,
        min_shared_concepts: u32,
        min_similarity: f64,
        top_n: Option<usize>,
        metric: &str,
        use_idf: bool,
    ) -> PyResult<Self> {
        // Reject malformed scalar arguments before indexing, including empty calls.
        let metric = SimilarityMetric::parse(metric)?;
        if !alpha.is_finite() || alpha <= 0.0 {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "alpha must be finite and greater than 0, got {alpha}"
            )));
        }
        if !min_similarity.is_finite() || min_similarity < 0.0 {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "min_similarity must be finite and nonnegative, got {min_similarity}"
            )));
        }

        // Resolve first-occurrence source order against the one prepared corpus.
        // Full unbounded calls alone use lexical canonical-pair filtering.
        let full_mode = source_ids.is_none();
        let input = prepare_input(objects, alpha, use_idf)?;
        let sources = resolve_sources(
            source_ids.as_deref(),
            &input.object_indices,
            input.objects.len(),
        )?;
        Ok(Self {
            input,
            sources,
            metric,
            min_shared_concepts,
            min_similarity,
            top_n,
            canonical_pairs_only: full_mode && top_n.is_none(),
            target_object_type: None,
        })
    }

    /// Score only the supplied contiguous source slice. Rayon workers own reusable
    /// dense accumulators for this batch; flattening ordered per-source rows avoids
    /// collecting a nested matrix for either one batch or the whole source set.
    fn score_batch(
        &self,
        source_batch: &[usize],
        progress: Option<&ProgressBar>,
        line_progress: Option<&Mutex<LineProgress>>,
    ) -> Vec<ScoredPair> {
        let object_count = self.input.objects.len();
        source_batch
            .par_iter()
            .map_init(
                || {
                    (
                        vec![0.0_f64; object_count],
                        vec![0_u32; object_count],
                        Vec::<usize>::new(),
                    )
                },
                |(numerators, shared_counts, touched), &source_index| {
                    let source = &self.input.objects[source_index];
                    if source.norm == 0.0 || self.top_n == Some(0) {
                        increment_progress(progress, line_progress, self.sources.len());
                        return Vec::new();
                    }

                    // Accumulate sparse postings into dense targets while excluding
                    // self, zero-norm, and noncanonical candidates before any work.
                    for &(concept_index, source_weight) in &source.weighted_concepts {
                        for &(target_index, target_weight) in &self.input.postings[concept_index] {
                            if target_index == source_index
                                || self.input.objects[target_index].norm == 0.0
                                || self.target_object_type.as_ref().is_some_and(|target| {
                                    !opaque_id_has_type(
                                        &self.input.objects[target_index].id,
                                        target,
                                    )
                                })
                                || (self.canonical_pairs_only
                                    && source.id >= self.input.objects[target_index].id)
                            {
                                continue;
                            }
                            if shared_counts[target_index] == 0 {
                                touched.push(target_index);
                            }
                            shared_counts[target_index] += 1;
                            numerators[target_index] += match self.metric {
                                SimilarityMetric::Cosine | SimilarityMetric::Tanimoto => {
                                    source_weight * target_weight
                                }
                                SimilarityMetric::WeightedJaccard => {
                                    source_weight.min(target_weight)
                                }
                            };
                        }
                    }

                    // Drain only touched targets and reset their dense slots so the
                    // same worker buffers remain correct for its next source.
                    let mut candidates = Vec::with_capacity(touched.len());
                    for &target_index in touched.iter() {
                        let shared_count = shared_counts[target_index];
                        let raw_numerator = numerators[target_index];
                        shared_counts[target_index] = 0;
                        numerators[target_index] = 0.0;
                        if shared_count < self.min_shared_concepts {
                            continue;
                        }
                        if self.canonical_pairs_only
                            && source.id >= self.input.objects[target_index].id
                        {
                            continue;
                        }

                        // Complete-vector denominators and evidence are shared by
                        // full and batch entry points without any recomputation drift.
                        let target = &self.input.objects[target_index];
                        let denominator = match self.metric {
                            SimilarityMetric::Cosine => source.norm * target.norm,
                            SimilarityMetric::Tanimoto => {
                                source.norm * source.norm + target.norm * target.norm
                                    - raw_numerator
                            }
                            SimilarityMetric::WeightedJaccard => {
                                source.weight_sum + target.weight_sum - raw_numerator
                            }
                        };
                        if denominator > 0.0 {
                            let similarity = raw_numerator / denominator;
                            if similarity >= self.min_similarity {
                                candidates.push(Candidate {
                                    target_index,
                                    raw_numerator,
                                    shared_count,
                                    similarity,
                                });
                            }
                        }
                    }
                    touched.clear();

                    // Apply top-N independently per source, then restore the exact
                    // similarity-descending and target-ID-ascending total order.
                    if let Some(limit) = self.top_n {
                        if candidates.len() > limit {
                            candidates.select_nth_unstable_by(limit, |left, right| {
                                compare_candidates(left, right, &self.input.objects)
                            });
                            candidates.truncate(limit);
                        }
                    }
                    candidates.sort_unstable_by(|left, right| {
                        compare_candidates(left, right, &self.input.objects)
                    });
                    increment_progress(progress, line_progress, self.sources.len());
                    candidates
                        .into_iter()
                        .map(|candidate| {
                            let target = &self.input.objects[candidate.target_index];
                            (
                                source.id.clone(),
                                target.id.clone(),
                                candidate.raw_numerator,
                                candidate.shared_count,
                                source.norm,
                                target.norm,
                                source.weight_sum,
                                target.weight_sum,
                                candidate.similarity,
                            )
                        })
                        .collect()
                },
            )
            .flat_map_iter(|rows| rows.into_iter())
            .collect()
    }
}

/// Estimate remaining time from the completed fraction only when enough completed
/// work exists for a meaningful average. This cannot predict a future I/O stall,
/// but unlike a windowed sampler it cannot confuse recent and cumulative throughput.
fn average_remaining_seconds(
    completed: u64,
    total: u64,
    elapsed_seconds: f64,
) -> Option<(f64, f64)> {
    if completed == 0
        || completed >= total
        || !elapsed_seconds.is_finite()
        || elapsed_seconds <= 0.0
    {
        return None;
    }
    let rate = completed as f64 / elapsed_seconds;
    let seconds = (total - completed) as f64 / rate;
    rate.is_finite().then_some((rate, seconds))
}

/// Format seconds as a compact human-readable estimate with explicit units.
fn display_duration(seconds: f64) -> String {
    let seconds = seconds.ceil().max(0.0) as u64;
    if seconds >= 3600 {
        format!("{}h{:02}m", seconds / 3600, (seconds % 3600) / 60)
    } else if seconds >= 60 {
        format!("{}m{:02}s", seconds / 60, seconds % 60)
    } else {
        format!("{}s", seconds)
    }
}

/// Format one plain output line from an actual completion count. Cumulative mean
/// remaining time is omitted before work starts and after completion, where no
/// estimate is meaningful; elapsed time still describes observed work only.
fn format_progress_line(
    timestamp: &str,
    progress_label: &str,
    percent: u64,
    completed: u64,
    total: u64,
    elapsed_seconds: f64,
) -> String {
    let remaining = average_remaining_seconds(completed, total, elapsed_seconds)
        .map(|(_rate, seconds)| format!(", mean remaining={}", display_duration(seconds)))
        .unwrap_or_default();
    format!(
        "[{timestamp}] Rust {progress_label}: {percent}% complete ({completed}/{total} objects, elapsed={}{remaining})",
        display_duration(elapsed_seconds)
    )
}

/// LineProgress serializes both the actual source count and milestone cursor.
/// A fast worker can cross several deciles before printing, so advancement loops
/// through every crossed label in order instead of emitting only the newest one.
pub(crate) struct LineProgress {
    total: u64,
    completed: u64,
    next_milestone: u64,
    started: Instant,
    label: String,
}

impl LineProgress {
    fn new(total: u64, progress_label: &str) -> Self {
        Self {
            total,
            completed: 0,
            next_milestone: 10,
            started: Instant::now(),
            label: progress_label.replace(['\r', '\n'], " "),
        }
    }

    /// Render the one initial zero-percent observation without advancing the count.
    fn initial_at(&self, timestamp: &str, elapsed_seconds: f64) -> String {
        format_progress_line(
            timestamp,
            &self.label,
            0,
            self.completed,
            self.total,
            elapsed_seconds,
        )
    }

    /// Record one completion at a deterministic observation point and return every
    /// newly reached decile. The same pure formatting path serves tests and live output.
    fn advance_at(&mut self, timestamp: &str, elapsed_seconds: f64) -> Vec<String> {
        if self.completed >= self.total {
            return Vec::new();
        }
        self.completed += 1;
        let reached_percent = ((u128::from(self.completed) * 100) / u128::from(self.total)) as u64;
        let mut lines = Vec::new();
        while self.next_milestone <= reached_percent && self.next_milestone <= 100 {
            lines.push(format_progress_line(
                timestamp,
                &self.label,
                self.next_milestone,
                self.completed,
                self.total,
                elapsed_seconds,
            ));
            self.next_milestone += 10;
        }
        lines
    }

    fn initial(&self) -> String {
        self.initial_at(
            &Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
            self.started.elapsed().as_secs_f64(),
        )
    }

    fn advance(&mut self) -> Vec<String> {
        self.advance_at(
            &Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
            self.started.elapsed().as_secs_f64(),
        )
    }
}

/// Advance one actual source through exactly one selected reporter. Bar updates
/// keep their atomic Indicatif position and cumulative mean ETA; line updates hold
/// the mutex through output so parallel workers cannot reorder or repeat deciles.
pub(crate) fn increment_progress(
    progress: Option<&ProgressBar>,
    line_progress: Option<&Mutex<LineProgress>>,
    source_total: usize,
) {
    if let Some(bar) = progress {
        bar.inc(1);
        if let Some((rate, seconds)) = average_remaining_seconds(
            bar.position(),
            source_total as u64,
            bar.elapsed().as_secs_f64(),
        ) {
            bar.set_message(format!(
                "{rate:.4}/s | mean remaining {}",
                display_duration(seconds)
            ));
        }
        return;
    }

    let Some(line_progress) = line_progress else {
        return;
    };
    let mut reporter = line_progress
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for line in reporter.advance() {
        eprintln!("{line}");
    }
}

/// Convert the selected source count once for either progress representation.
fn source_total(source_count: usize) -> PyResult<u64> {
    u64::try_from(source_count).map_err(|_| {
        PyErr::new::<PyValueError, _>("source count cannot be represented by the progress reporter")
    })
}

/// Construct the default global Indicatif reporter for an entire source selection.
/// Batch iterators retain it across calls, so positions never restart at zero.
pub(crate) fn make_progress(
    source_count: usize,
    progress_label: &str,
) -> PyResult<Option<ProgressBar>> {
    if source_count == 0 {
        return Ok(None);
    }
    let bar = ProgressBar::new(source_total(source_count)?);
    let safe_label = progress_label.replace('{', "[").replace('}', "]");
    bar.set_style(
        ProgressStyle::with_template(
            &format!("{{spinner:.green}} Rust {safe_label} scoring [{{elapsed_precise}}] [{{bar:36.cyan/blue}}] {{pos}}/{{len}} objects ({{percent}}%) | {{msg}}"),
        )
        .expect("the fixed native progress template must be valid"),
    );
    Ok(Some(bar))
}

/// Construct the nohup-friendly reporter and immediately expose genuine zero work.
/// Empty selections remain completely silent because there is no total to report.
pub(crate) fn make_line_progress(
    source_count: usize,
    progress_label: &str,
) -> PyResult<Option<Mutex<LineProgress>>> {
    if source_count == 0 {
        return Ok(None);
    }
    let reporter = Mutex::new(LineProgress::new(
        source_total(source_count)?,
        progress_label,
    ));
    eprintln!(
        "{}",
        reporter
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .initial()
    );
    Ok(Some(reporter))
}

/// Retain one prepared index and one global progress bar while returning results
/// for at most `batch_size` sources per `__next__` call. Empty lists are meaningful
/// completed source batches; `None` alone signals exhaustion. The complete target
/// index remains resident, but result-row native/Python peaks scale with a batch.
#[pyclass]
struct ObjectScoreBatchIterator {
    scoring: PreparedScoring,
    batch_size: usize,
    position: usize,
    progress: Option<ProgressBar>,
    line_progress: Option<Mutex<LineProgress>>,
    progress_finished: bool,
}

impl ObjectScoreBatchIterator {
    /// Finish the shared reporter once without changing its final source position.
    fn finish_progress(&mut self) {
        if !self.progress_finished {
            if let Some(bar) = &self.progress {
                bar.finish_with_message("object scoring complete");
            }
            self.progress_finished = true;
        }
    }

    /// Advance with a length-bounded slice calculation instead of an unchecked
    /// position-plus-batch addition, then return only this source batch's rows.
    fn next_rows(&mut self) -> Option<Vec<ScoredPair>> {
        if self.position == self.scoring.sources.len() {
            self.finish_progress();
            return None;
        }
        let batch_length = self
            .batch_size
            .min(self.scoring.sources.len() - self.position);
        let batch_end = self.position + batch_length;
        let rows = self.scoring.score_batch(
            &self.scoring.sources[self.position..batch_end],
            self.progress.as_ref(),
            self.line_progress.as_ref(),
        );
        self.position = batch_end;
        if self.position == self.scoring.sources.len() {
            self.finish_progress();
        }
        Some(rows)
    }
}

#[pymethods]
impl ObjectScoreBatchIterator {
    /// Prepare opaque vectors once and configure incremental source-batch scoring.
    #[new]
    #[pyo3(signature = (objects, source_ids=None, alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None, metric="cosine", use_idf=false, progress_label="objects", batch_size=128, progress_mode="bar", target_object_type=None))]
    fn new(
        objects: Vec<(String, Vec<(String, f64)>)>,
        source_ids: Option<Vec<String>>,
        alpha: f64,
        min_shared_concepts: u32,
        min_similarity: f64,
        top_n: Option<usize>,
        metric: &str,
        use_idf: bool,
        progress_label: &str,
        batch_size: usize,
        progress_mode: &str,
        target_object_type: Option<&str>,
    ) -> PyResult<Self> {
        let progress_mode = ProgressMode::parse(progress_mode)?;
        if batch_size == 0 {
            return Err(PyErr::new::<PyValueError, _>(
                "batch_size must be greater than zero",
            ));
        }
        let mut scoring = PreparedScoring::new(
            objects,
            source_ids,
            alpha,
            min_shared_concepts,
            min_similarity,
            top_n,
            metric,
            use_idf,
        )?;
        scoring.target_object_type = target_object_type.map(str::to_string);
        let (progress, line_progress) = match progress_mode {
            ProgressMode::Bar => (make_progress(scoring.sources.len(), progress_label)?, None),
            ProgressMode::Lines => (
                None,
                make_line_progress(scoring.sources.len(), progress_label)?,
            ),
        };
        Ok(Self {
            scoring,
            batch_size,
            position: 0,
            progress,
            line_progress,
            progress_finished: false,
        })
    }

    /// Return up to one configured source batch, or an explicit None after exhaustion.
    /// Returning a Python object prevents PyO3's special Option-to-StopIteration mapping.
    fn __next__(&mut self, py: Python<'_>) -> PyResult<PyObject> {
        Ok(self.next_rows().into_pyobject(py)?.unbind())
    }
}

/// Preserve the original materializing API over the shared prepared scoring core.
/// Its return shape remains one flat list whose numerical and ordering semantics
/// exactly match incremental batches concatenated in source order.
#[pyfunction]
#[pyo3(signature = (objects, source_ids=None, alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None, metric="cosine", use_idf=false, progress_label="objects", progress_mode="bar"))]
pub fn score_objects(
    objects: Vec<(String, Vec<(String, f64)>)>,
    source_ids: Option<Vec<String>>,
    alpha: f64,
    min_shared_concepts: u32,
    min_similarity: f64,
    top_n: Option<usize>,
    metric: &str,
    use_idf: bool,
    progress_label: &str,
    progress_mode: &str,
) -> PyResult<Vec<ScoredPair>> {
    // Parse display policy before preparation so a typo cannot trigger expensive work.
    let progress_mode = ProgressMode::parse(progress_mode)?;

    // Legacy callers still request one full result, but preparation and scoring
    // logic are identical to the bounded iterator rather than a parallel copy.
    let scoring = PreparedScoring::new(
        objects,
        source_ids,
        alpha,
        min_shared_concepts,
        min_similarity,
        top_n,
        metric,
        use_idf,
    )?;
    let (progress, line_progress) = match progress_mode {
        ProgressMode::Bar => (make_progress(scoring.sources.len(), progress_label)?, None),
        ProgressMode::Lines => (
            None,
            make_line_progress(scoring.sources.len(), progress_label)?,
        ),
    };
    let rows = scoring.score_batch(&scoring.sources, progress.as_ref(), line_progress.as_ref());
    if let Some(bar) = progress {
        bar.finish_with_message("object scoring complete");
    }
    Ok(rows)
}

/// Preserve the original Python entry point solely as a compatibility alias.
/// New integrations call the object-generic API accepting the same sparse vectors,
/// metrics, source scopes, and optional progress labels.
#[pyfunction]
#[pyo3(name = "score_courses", signature = (objects, source_ids=None, alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None, metric="cosine", use_idf=false, progress_label="objects", progress_mode="bar"))]
fn score_courses_compat(
    objects: Vec<(String, Vec<(String, f64)>)>,
    source_ids: Option<Vec<String>>,
    alpha: f64,
    min_shared_concepts: u32,
    min_similarity: f64,
    top_n: Option<usize>,
    metric: &str,
    use_idf: bool,
    progress_label: &str,
    progress_mode: &str,
) -> PyResult<Vec<ScoredPair>> {
    score_objects(
        objects,
        source_ids,
        alpha,
        min_shared_concepts,
        min_similarity,
        top_n,
        metric,
        use_idf,
        progress_label,
        progress_mode,
    )
}

/// Register both materializing functions and the reusable prepared-index iterator.
/// The former course-named function remains a compatibility alias for old callers.
#[pymodule]
fn object_similarity_rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(score_objects, m)?)?;
    m.add_function(wrap_pyfunction!(score_courses_compat, m)?)?;
    m.add_class::<ObjectScoreBatchIterator>()?;
    m.add_class::<sqlite::SqliteScoreBatchIterator>()?;
    m.add_function(wrap_pyfunction!(sqlite::prepare_sqlite_score_corpus, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn concepts(entries: &[(&str, f64)]) -> Vec<(String, f64)> {
        entries
            .iter()
            .map(|(id, score)| ((*id).to_string(), *score))
            .collect()
    }

    fn object(id: &str, entries: &[(&str, f64)]) -> (String, Vec<(String, f64)>) {
        (id.to_string(), concepts(entries))
    }

    fn score_objects_cosine(
        objects: Vec<(String, Vec<(String, f64)>)>,
        source_ids: Option<Vec<String>>,
        alpha: f64,
        min_shared_concepts: u32,
        min_similarity: f64,
        top_n: Option<usize>,
    ) -> PyResult<Vec<ScoredPair>> {
        score_objects(
            objects,
            source_ids,
            alpha,
            min_shared_concepts,
            min_similarity,
            top_n,
            "cosine",
            false,
            "objects",
            "bar",
        )
    }

    fn assert_close(actual: f64, expected: f64) {
        let tolerance = 1e-12 * expected.abs().max(1.0);
        assert!(
            (actual - expected).abs() <= tolerance,
            "expected {expected}, got {actual}"
        );
    }

    #[test]
    fn powered_cosine_returns_raw_numerator_norms_and_distinct_overlap() {
        let input = vec![
            object("A", &[("x", 2.0), ("y", 1.0)]),
            object("B", &[("x", 1.0), ("y", 3.0)]),
        ];

        let rows = score_objects_cosine(input, None, 2.0, 1, 0.0, None).unwrap();

        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!((row.0.as_str(), row.1.as_str()), ("A", "B"));
        assert_eq!(row.3, 2);
        assert_close(row.2, 13.0);
        assert_close(row.4, 17.0_f64.sqrt());
        assert_close(row.5, 82.0_f64.sqrt());
        assert_close(row.6, 5.0);
        assert_close(row.7, 10.0);
        assert_close(row.8, 13.0 / (17.0_f64.sqrt() * 82.0_f64.sqrt()));
    }

    #[test]
    fn cosine_is_invariant_when_all_input_scores_are_scaled() {
        let base = vec![
            object("A", &[("x", 1.0), ("y", 2.0), ("z", 0.5)]),
            object("B", &[("x", 3.0), ("y", 1.0), ("z", 2.0)]),
        ];
        let scaled = vec![
            object("A", &[("x", 7.0), ("y", 14.0), ("z", 3.5)]),
            object("B", &[("x", 21.0), ("y", 7.0), ("z", 14.0)]),
        ];

        let base_rows = score_objects_cosine(base, None, 1.7, 1, 0.0, None).unwrap();
        let scaled_rows = score_objects_cosine(scaled, None, 1.7, 1, 0.0, None).unwrap();

        assert_eq!(base_rows.len(), 1);
        assert_eq!(scaled_rows.len(), 1);
        assert_eq!(base_rows[0].3, scaled_rows[0].3);
        assert_close(scaled_rows[0].8, base_rows[0].8);
    }

    #[test]
    fn minimum_shared_count_filters_pairs_with_insufficient_overlap() {
        let input = vec![
            object("A", &[("x", 2.0), ("y", 1.0)]),
            object("B", &[("x", 5.0)]),
            object("C", &[("x", 1.0), ("y", 3.0)]),
        ];

        let rows = score_objects_cosine(input, None, 1.0, 2, 0.0, None).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].0.as_str(), rows[0].1.as_str()), ("A", "C"));
        assert_eq!(rows[0].3, 2);
    }

    #[test]
    fn source_validation_rejects_every_unknown_requested_id() {
        let input = vec![object("known", &[("x", 1.0)])];

        let error =
            score_objects_cosine(input, Some(vec!["missing".to_string()]), 1.0, 1, 0.0, None)
                .expect_err("an unknown source must fail");

        let message = error.to_string();
        assert!(message.contains("unknown source object ID `missing`"));
    }

    #[test]
    fn focused_top_n_is_directed_and_breaks_score_ties_by_target_id() {
        let input = vec![
            object("A", &[("x", 1.0)]),
            object("C", &[("x", 1.0)]),
            object("B", &[("x", 1.0)]),
            object("E", &[("x", 1.0)]),
        ];

        let rows =
            score_objects_cosine(input, Some(vec!["A".to_string()]), 1.0, 1, 0.0, Some(2)).unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "A");
        assert_eq!(rows[0].1, "B");
        assert_eq!(rows[1].0, "A");
        assert_eq!(rows[1].1, "C");
        assert!(rows.iter().all(|row| row.8 == 1.0));
    }

    #[test]
    fn full_unbounded_mode_emits_only_canonical_lexical_pairs() {
        // Input order deliberately differs from lexical order so compact source
        // indices cannot accidentally stand in for the canonical ID comparison.
        let input = vec![
            object("z", &[("x", 1.0)]),
            object("a", &[("x", 1.0)]),
            object("m", &[("x", 1.0)]),
        ];

        let rows = score_objects_cosine(input, None, 1.0, 1, 0.0, None).unwrap();
        let pairs: Vec<(&str, &str)> = rows
            .iter()
            .map(|row| (row.0.as_str(), row.1.as_str()))
            .collect();

        assert_eq!(pairs, vec![("a", "m"), ("a", "z"), ("m", "z")]);
        assert!(rows.iter().all(|row| row.0 < row.1));
    }

    #[test]
    fn full_top_n_can_return_both_directed_orientations() {
        let input = vec![object("B", &[("x", 1.0)]), object("A", &[("x", 1.0)])];

        let rows = score_objects_cosine(input, None, 1.0, 1, 0.0, Some(1)).unwrap();
        let pairs: Vec<(&str, &str)> = rows
            .iter()
            .map(|row| (row.0.as_str(), row.1.as_str()))
            .collect();

        assert_eq!(pairs, vec![("B", "A"), ("A", "B")]);
    }

    #[test]
    fn weighted_jaccard_is_sensitive_to_absolute_confidence() {
        let lower_target = score_objects(
            vec![
                object("A", &[("x", 1.0)]),
                object("B", &[("x", 1.0), ("y", 1.0)]),
            ],
            None,
            1.0,
            1,
            0.0,
            None,
            "weighted_jaccard",
            false,
            "objects",
            "bar",
        )
        .unwrap();
        let higher_target = score_objects(
            vec![
                object("A", &[("x", 1.0)]),
                object("B", &[("x", 2.0), ("y", 2.0)]),
            ],
            None,
            1.0,
            1,
            0.0,
            None,
            "weighted-jaccard",
            false,
            "objects",
            "bar",
        )
        .unwrap();

        assert_eq!(lower_target.len(), 1);
        assert_eq!(higher_target.len(), 1);
        assert_close(lower_target[0].2, 1.0);
        assert_close(lower_target[0].6, 1.0);
        assert_close(lower_target[0].7, 2.0);
        assert_close(lower_target[0].8, 0.5);
        assert_close(higher_target[0].2, 1.0);
        assert_close(higher_target[0].6, 1.0);
        assert_close(higher_target[0].7, 4.0);
        assert_close(higher_target[0].8, 0.25);
    }

    #[test]
    fn tanimoto_uses_squared_l2_norms_minus_dot_product() {
        let rows = score_objects(
            vec![
                object("A", &[("x", 2.0), ("y", 1.0)]),
                object("B", &[("x", 1.0), ("y", 3.0)]),
            ],
            None,
            2.0,
            1,
            0.0,
            None,
            "tanimoto",
            false,
            "objects",
            "bar",
        )
        .unwrap();

        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_close(row.2, 13.0);
        assert_eq!(row.3, 2);
        assert_close(row.4, 17.0_f64.sqrt());
        assert_close(row.5, 82.0_f64.sqrt());
        assert_close(row.6, 5.0);
        assert_close(row.7, 10.0);
        assert_close(row.8, 13.0 / (17.0 + 82.0 - 13.0));
    }

    #[test]
    fn cosine_default_retains_original_dot_product_score() {
        let rows = score_objects(
            vec![
                object("A", &[("x", 3.0), ("y", 4.0)]),
                object("B", &[("y", 8.0), ("z", 6.0)]),
            ],
            None,
            1.0,
            1,
            0.0,
            None,
            "cosine",
            false,
            "objects",
            "bar",
        )
        .unwrap();

        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_close(row.2, 32.0);
        assert_eq!(row.3, 1);
        assert_close(row.4, 5.0);
        assert_close(row.5, 10.0);
        assert_close(row.6, 7.0);
        assert_close(row.7, 14.0);
        assert_close(row.8, 32.0 / (5.0 * 10.0));
    }

    #[test]
    fn idf_downweights_ubiquitous_concepts_and_retains_discriminative_ones() {
        let payload = || {
            vec![
                object("A", &[("common", 1.0), ("rare", 2.0)]),
                object("B", &[("common", 1.0), ("rare", 1.0)]),
                object("C", &[("common", 1.0), ("unique", 1.0)]),
            ]
        };
        let sources = || Some(vec!["A".to_string()]);
        let baseline = score_objects(
            payload(),
            sources(),
            1.0,
            1,
            0.0,
            None,
            "cosine",
            false,
            "objects",
            "bar",
        )
        .unwrap();
        let idf_rows = score_objects(
            payload(),
            sources(),
            1.0,
            1,
            0.0,
            None,
            "cosine",
            true,
            "objects",
            "bar",
        )
        .unwrap();

        assert_eq!(baseline[0].1, "B");
        assert_eq!(idf_rows.len(), 2);
        assert_eq!(idf_rows[0].1, "B");
        let rare_idf = (4.0_f64 / 3.0).ln();
        assert_close(idf_rows[0].2, 2.0 * rare_idf * rare_idf);
        assert!(idf_rows[0].2 > 0.0);
        assert!(idf_rows[0].2 < baseline[0].2);
        assert_close(idf_rows[0].4, 2.0 * rare_idf);
        assert_close(idf_rows[0].5, rare_idf);
        assert_close(idf_rows[0].6, 2.0 * rare_idf);
        assert_close(idf_rows[0].7, rare_idf);
        assert_close(idf_rows[0].8, 1.0);
    }

    #[test]
    fn validation_rejects_unknown_similarity_metrics() {
        let error = score_objects(
            Vec::new(),
            None,
            1.0,
            1,
            0.0,
            None,
            "euclidean",
            false,
            "objects",
            "bar",
        )
        .expect_err("an unknown metric must fail before payload processing");

        let message = error.to_string();
        assert!(message.contains("unknown metric `euclidean`"));
        assert!(message.contains("cosine"));
        assert!(message.contains("weighted_jaccard"));
        assert!(message.contains("tanimoto"));
    }

    #[test]
    fn validation_rejects_duplicate_entries_and_invalid_numeric_arguments() {
        let duplicate = vec![object("A", &[("x", 1.0), ("x", 2.0)])];
        let duplicate_error = score_objects_cosine(duplicate, None, 1.0, 1, 0.0, None)
            .expect_err("duplicate object-concept entries must fail");
        assert!(duplicate_error
            .to_string()
            .contains("duplicate object-concept entry"));

        let negative = vec![object("A", &[("x", -1.0)])];
        assert!(score_objects_cosine(negative, None, 1.0, 1, 0.0, None).is_err());

        let non_finite = vec![object("A", &[("x", f64::NAN)])];
        assert!(score_objects_cosine(non_finite, None, 1.0, 1, 0.0, None).is_err());

        let valid = || vec![object("A", &[("x", 1.0)])];
        assert!(score_objects_cosine(valid(), None, 0.0, 1, 0.0, None).is_err());
        assert!(score_objects_cosine(valid(), None, f64::INFINITY, 1, 0.0, None).is_err());
        assert!(score_objects_cosine(valid(), None, 1.0, 1, -0.1, None).is_err());
    }

    #[test]
    fn zero_norm_objects_are_skipped_without_hiding_other_pairs() {
        let input = vec![
            object("A", &[("x", 1.0)]),
            object("B", &[("x", 0.0)]),
            object("C", &[("x", 2.0)]),
        ];

        let rows = score_objects_cosine(input, None, 1.0, 1, 0.0, None).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].0.as_str(), rows[0].1.as_str()), ("A", "C"));
    }

    #[test]
    fn batch_iteration_exactly_matches_directed_full_scoring() {
        let payload = || {
            vec![
                object("A", &[("x", 2.0), ("y", 1.0)]),
                object("B", &[("x", 1.0), ("y", 3.0)]),
                object("C", &[("x", 1.0), ("z", 2.0)]),
                object("D", &[("x", 2.0), ("y", 1.0)]),
                object("empty", &[]),
            ]
        };
        let sources = || {
            Some(vec![
                "C".to_string(),
                "A".to_string(),
                "D".to_string(),
                "A".to_string(),
                "empty".to_string(),
            ])
        };
        let expected = score_objects(
            payload(),
            sources(),
            1.3,
            1,
            0.0,
            Some(2),
            "cosine",
            true,
            "objects",
            "bar",
        )
        .unwrap();
        let mut batches = ObjectScoreBatchIterator::new(
            payload(),
            sources(),
            1.3,
            1,
            0.0,
            Some(2),
            "cosine",
            true,
            "objects",
            2,
            "bar",
            None,
        )
        .unwrap();

        // Two source batches include one valid zero-norm source. Concatenating their
        // rows must reproduce the old flat output, including duplicate-source
        // coalescing and first-occurrence source order, without dropping empty work.
        let first = batches.next_rows().unwrap();
        let second = batches.next_rows().unwrap();
        let flattened = [first, second].concat();
        assert_eq!(flattened, expected);
        assert!(batches.next_rows().is_none());
        assert!(batches.next_rows().is_none());
    }

    #[test]
    fn batch_iteration_preserves_canonical_deduplication_and_source_order() {
        let payload = || {
            vec![
                object("z", &[("x", 1.0), ("y", 2.0)]),
                object("a", &[("x", 2.0), ("y", 1.0)]),
                object("m", &[("x", 1.0), ("y", 1.0)]),
                object("b", &[("x", 3.0), ("y", 0.5)]),
            ]
        };
        let expected = score_objects_cosine(payload(), None, 1.7, 1, 0.0, None).unwrap();
        let mut batches = ObjectScoreBatchIterator::new(
            payload(),
            None,
            1.7,
            1,
            0.0,
            None,
            "cosine",
            false,
            "objects",
            2,
            "bar",
            None,
        )
        .unwrap();

        // Canonical lexical filtering crosses every batch boundary, so no unordered
        // pair may be repeated when independently scored source slices are joined.
        let mut flattened = Vec::new();
        while let Some(rows) = batches.next_rows() {
            flattened.extend(rows);
        }
        assert_eq!(flattened, expected);
        assert!(flattened.iter().all(|row| row.0 < row.1));
    }

    #[test]
    fn progress_is_one_global_total_across_batches_and_stops_at_exhaustion() {
        let payload = vec![
            object("A", &[("x", 1.0)]),
            object("B", &[("x", 1.0)]),
            object("C", &[("x", 1.0)]),
        ];
        let mut batches = ObjectScoreBatchIterator::new(
            payload,
            None,
            1.0,
            1,
            0.0,
            Some(1),
            "cosine",
            false,
            "objects",
            1,
            "bar",
            None,
        )
        .unwrap();

        // Every source advances the same bar by exactly one, including the final
        // batch. Further calls return None without incrementing past the total.
        let progress = batches.progress.as_ref().unwrap().clone();
        assert_eq!(progress.length(), Some(3));
        assert_eq!(progress.position(), 0);
        for completed in 1..=3 {
            assert!(batches.next_rows().is_some());
            assert_eq!(progress.position(), completed);
            assert_eq!(progress.length(), Some(3));
        }
        assert!(batches.next_rows().is_none());
        assert_eq!(progress.position(), 3);
    }

    #[test]
    fn lines_emit_every_ordered_decile_across_batches_and_never_repeat_completion() {
        let mut progress = LineProgress::new(25, "objects");
        let mut lines = vec![progress.initial_at("test-time", 0.0)];

        // Uneven simulated source batches cross several deciles at once. The helper
        // must retain one counter and one milestone cursor throughout all three batches.
        for batch_size in [7, 7, 11] {
            for _ in 0..batch_size {
                lines.extend(progress.advance_at("test-time", 10.0));
            }
        }

        let percentages: Vec<u64> = lines
            .iter()
            .map(|line| {
                line.split(": ")
                    .nth(1)
                    .unwrap()
                    .split('%')
                    .next()
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect();
        assert_eq!(percentages, (0..=100).step_by(10).collect::<Vec<_>>());
        assert_eq!(
            lines[0],
            "[test-time] Rust objects: 0% complete (0/25 objects, elapsed=0s)"
        );
        assert!(lines.last().unwrap().contains("(25/25 objects,"));
        assert!(!lines.last().unwrap().contains("mean remaining"));
        assert!(lines.iter().all(|line| !line.contains(['\r', '\x1b'])));

        // Further completion requests are idempotent, which is also the behavior used
        // by repeated iterator calls after exhaustion.
        assert!(progress.advance_at("test-time", 11.0).is_empty());
        assert_eq!(progress.completed, 25);
        assert_eq!(progress.next_milestone, 110);
        assert!(make_line_progress(0, "objects").unwrap().is_none());
    }

    #[test]
    fn line_progress_keeps_one_actual_count_across_native_batches() {
        let payload = vec![
            object("A", &[("x", 1.0)]),
            object("B", &[("x", 1.0)]),
            object("C", &[("x", 1.0)]),
        ];
        let mut batches = ObjectScoreBatchIterator::new(
            payload,
            None,
            1.0,
            1,
            0.0,
            Some(1),
            "cosine",
            false,
            "objects",
            1,
            "lines",
            None,
        )
        .unwrap();

        // The line reporter replaces rather than supplements the default bar and uses
        // the same global source count even though only one source is scored per call.
        assert!(batches.progress.is_none());
        for expected in 1..=3 {
            assert!(batches.next_rows().is_some());
            assert_eq!(
                batches
                    .line_progress
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .completed,
                expected
            );
        }
        assert!(batches.next_rows().is_none());
        assert_eq!(
            batches
                .line_progress
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .completed,
            3
        );
    }

    #[test]
    fn invalid_progress_mode_is_rejected_before_input_preparation() {
        let error = match ObjectScoreBatchIterator::new(
            Vec::new(),
            None,
            1.0,
            1,
            0.0,
            None,
            "also-invalid",
            false,
            "objects",
            128,
            "tty",
            None,
        ) {
            Err(error) => error,
            Ok(_) => panic!("an unknown progress mode must fail"),
        };
        assert!(error.to_string().contains("unknown progress_mode `tty`"));

        let direct_error = score_objects(
            Vec::new(),
            None,
            1.0,
            1,
            0.0,
            None,
            "also-invalid",
            false,
            "objects",
            "tty",
        )
        .expect_err("the materializing entry point validates the same mode first");
        assert!(direct_error
            .to_string()
            .contains("unknown progress_mode `tty`"));
    }

    #[test]
    fn oversized_and_empty_batches_have_distinct_completion_semantics() {
        let mut oversized = ObjectScoreBatchIterator::new(
            vec![object("A", &[("x", 1.0)]), object("B", &[("x", 1.0)])],
            None,
            1.0,
            1,
            0.0,
            Some(1),
            "cosine",
            false,
            "objects",
            100,
            "bar",
            None,
        )
        .unwrap();

        // A batch larger than the whole input returns once, while no selected
        // sources returns None immediately. Neither path repeats a completed batch.
        assert!(oversized.next_rows().is_some());
        assert!(oversized.next_rows().is_none());
        let mut empty = ObjectScoreBatchIterator::new(
            Vec::new(),
            None,
            1.0,
            1,
            0.0,
            None,
            "cosine",
            false,
            "objects",
            128,
            "bar",
            None,
        )
        .unwrap();
        assert!(empty.next_rows().is_none());

        // A nonempty zero-norm source still represents completed work even though
        // its one overlarge batch contains no result rows.
        let mut zero_norm = ObjectScoreBatchIterator::new(
            vec![object("empty", &[])],
            Some(vec!["empty".to_string()]),
            1.0,
            1,
            0.0,
            None,
            "cosine",
            false,
            "objects",
            128,
            "bar",
            None,
        )
        .unwrap();
        assert_eq!(zero_norm.next_rows(), Some(Vec::new()));
        assert!(zero_norm.next_rows().is_none());
    }

    #[test]
    fn batch_size_zero_is_rejected_before_scoring() {
        let error = match ObjectScoreBatchIterator::new(
            Vec::new(),
            None,
            1.0,
            1,
            0.0,
            None,
            "cosine",
            false,
            "objects",
            0,
            "bar",
            None,
        ) {
            Err(error) => error,
            Ok(_) => panic!("a zero source batch cannot make progress"),
        };

        assert!(error
            .to_string()
            .contains("batch_size must be greater than zero"));
    }

    #[test]
    fn native_iterator_filters_exact_target_type_before_top_n() {
        let objects = vec![
            object("6:Person:P", &[("x", 1.0)]),
            object("6:Person:Q", &[("x", 100.0)]),
            object("1:C:X", &[("x", 100.0)]),
            object("6:Course:C", &[("x", 0.0001)]),
            object("11:CourseExtra:X", &[("x", 100.0)]),
        ];
        let mut iterator = ObjectScoreBatchIterator::new(
            objects,
            Some(vec!["6:Person:P".to_string()]),
            1.0,
            1,
            0.0,
            Some(1),
            "cosine",
            false,
            "objects",
            1,
            "bar",
            Some("Course"),
        )
        .unwrap();

        let rows = iterator.next_rows().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "6:Course:C");
        assert!(iterator.next_rows().is_none());
        assert!(opaque_id_has_type("6:Course:C", "Course"));
        assert!(!opaque_id_has_type("11:CourseExtra:X", "Course"));
    }

    /// Verify ETA uses elapsed completed work, including realistic large progress.
    #[test]
    fn remaining_time_uses_one_global_average_rate() {
        let (rate, seconds) = average_remaining_seconds(15_782, 21_513, 2_071.0).unwrap();
        assert!((rate - 7.620).abs() < 0.01);
        assert!((seconds - 752.053).abs() < 0.01);
        assert_eq!(display_duration(seconds), "12m33s");
        assert_eq!(average_remaining_seconds(0, 100, 10.0), None);
        assert_eq!(average_remaining_seconds(100, 100, 10.0), None);
    }
}
