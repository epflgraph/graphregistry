//! This crate turns grouped sparse course-concept scores into exact cosine,
//! weighted Jaccard, or Tanimoto similarities without depending on a database,
//! network, filesystem, or Python-side data model. PyO3 provides the narrow
//! Python boundary, while the numeric pipeline assigns compact course and
//! concept indices, powers and optionally IDF-weights the scores, builds an
//! inverted index, and evaluates each requested source.
//!
//! Rayon workers own reusable dense accumulators rather than allocating a dense
//! row for every source. Sparse postings identify only targets that share a
//! concept, dense arrays collect their numerators and distinct overlap counts,
//! and a touched-target list restores every accumulator to zero before the next
//! source reuses it. Candidate filtering, directed top-N selection, and tuple
//! construction all happen in that worker; no global mutable state is involved.

use indicatif::{ProgressBar, ProgressStyle};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use rayon::prelude::*;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

/// The Python result keeps the original identifiers alongside the selected
/// metric's numerator, the complete-vector L2 norms and weight sums, the exact
/// shared-concept count, and the final similarity.
type ScoredPair = (String, String, f64, u32, f64, f64, f64, f64, f64);

/// The three alternatives share sparse preparation and candidate generation.
/// Parsing the metric once keeps string handling outside every scoring loop.
#[derive(Clone, Copy)]
enum SimilarityMetric {
    Cosine,
    WeightedJaccard,
    Tanimoto,
}

impl SimilarityMetric {
    fn parse(metric: &str) -> PyResult<Self> {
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

/// A prepared course owns its weighted sparse vector and precomputed
/// complete-vector summaries. Its concept indices are sorted so accumulation
/// order is independent of hash-map iteration and remains reproducible for a
/// fixed payload.
struct PreparedCourse {
    id: String,
    weighted_concepts: Vec<(usize, f64)>,
    norm: f64,
    weight_sum: f64,
}

/// Preparation is shared by all Rayon workers through immutable references.
/// Postings connect each compact concept to every course carrying that concept;
/// the lookup also lets source validation report unknown identifiers before any
/// parallel scoring starts.
struct PreparedInput {
    courses: Vec<PreparedCourse>,
    postings: Vec<Vec<(usize, f64)>>,
    course_indices: HashMap<String, usize>,
}

/// Candidates remain numeric until their final ordering is known. This keeps
/// selection cheap and defers cloning course IDs to the tuples actually returned.
struct Candidate {
    target_index: usize,
    raw_numerator: f64,
    shared_count: u32,
    similarity: f64,
}

/// Preparation validates the payload before converting it into compact numeric
/// vectors. Scores must be finite and nonnegative, and alpha must be finite and
/// positive so every powered weight is meaningful. Repeating a course ID or a
/// concept within one course is rejected rather than silently merging values;
/// consequently, document frequencies are exact and each posting visited for a
/// source concept contributes exactly one distinct shared concept. Zero scores
/// are retained as listed concepts even though their numeric contribution is
/// zero.
///
/// Concept vectors are sorted by compact index. When requested, IDF uses the
/// complete payload's group count and per-concept document frequency before any
/// final vectors are built. All complete-vector L2 norms and weight sums are
/// computed before postings are built in course-index order. Overflow in a
/// derived weight, norm, or sum is reported instead of reaching Python.
fn prepare_input(
    payload: Vec<(String, Vec<(String, f64)>)>,
    alpha: f64,
    use_idf: bool,
) -> PyResult<PreparedInput> {
    let course_count = payload.len();
    let mut courses = Vec::with_capacity(course_count);
    let mut course_indices = HashMap::with_capacity(course_count);
    let mut concept_indices: HashMap<String, usize> = HashMap::new();

    // Each outer group becomes exactly one course. In particular, duplicate
    // groups are not concatenated because that would hide ambiguous ownership
    // of course IDs and could manufacture additional shared-concept counts.
    for (course_id, raw_concepts) in payload {
        if course_indices.contains_key(&course_id) {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "duplicate course ID `{course_id}`"
            )));
        }

        let course_index = courses.len();
        let mut seen_concepts = HashSet::with_capacity(raw_concepts.len());
        let mut weighted_concepts = Vec::with_capacity(raw_concepts.len());

        // Compact concept IDs are assigned on first appearance. Validation
        // precedes insertion into the course vector, and duplicate detection is
        // per course so different courses may legitimately share the concept.
        for (concept_id, score) in raw_concepts {
            if !score.is_finite() {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "course `{course_id}`, concept `{concept_id}`: score must be finite, got {score}"
                )));
            }
            if score < 0.0 {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "course `{course_id}`, concept `{concept_id}`: score must be nonnegative, got {score}"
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
                    "duplicate course-concept entry for course `{course_id}` and concept `{concept_id}`"
                )));
            }

            let weight = score.powf(alpha);
            if !weight.is_finite() {
                return Err(PyErr::new::<PyValueError, _>(format!(
                    "course `{course_id}`, concept `{concept_id}`: score^alpha is not finite"
                )));
            }
            weighted_concepts.push((concept_index, weight));
        }

        weighted_concepts.sort_unstable_by_key(|&(concept_index, _)| concept_index);
        course_indices.insert(course_id.clone(), course_index);
        courses.push(PreparedCourse {
            id: course_id,
            weighted_concepts,
            norm: 0.0,
            weight_sum: 0.0,
        });
    }

    // Each validated course contributes at most one document to a concept's
    // frequency. Including empty course groups in N keeps IDF tied to the full
    // payload rather than only to nonempty vectors.
    let mut document_frequencies = vec![0_usize; concept_indices.len()];
    for course in &courses {
        for &(concept_index, _) in &course.weighted_concepts {
            document_frequencies[concept_index] += 1;
        }
    }
    let idf_by_concept = use_idf.then(|| {
        document_frequencies
            .iter()
            .map(|&document_frequency| {
                ((course_count as f64 + 1.0) / (document_frequency as f64 + 1.0)).ln()
            })
            .collect::<Vec<f64>>()
    });

    // Finalize every vector before constructing postings. The default path
    // leaves each score^alpha value untouched; the IDF path multiplies it by the
    // compact concept's precomputed factor.
    for course in &mut courses {
        if let Some(idf_by_concept) = &idf_by_concept {
            for (concept_index, weight) in &mut course.weighted_concepts {
                *weight *= idf_by_concept[*concept_index];
                if !weight.is_finite() {
                    return Err(PyErr::new::<PyValueError, _>(format!(
                        "course `{}`: IDF-adjusted weight is not finite",
                        course.id
                    )));
                }
            }
        }

        course.norm = course
            .weighted_concepts
            .iter()
            .map(|&(_, weight)| weight * weight)
            .sum::<f64>()
            .sqrt();
        if !course.norm.is_finite() {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "course `{}`: powered vector norm is not finite",
                course.id
            )));
        }
        course.weight_sum = course
            .weighted_concepts
            .iter()
            .map(|&(_, weight)| weight)
            .sum::<f64>();
        if !course.weight_sum.is_finite() {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "course `{}`: weighted vector sum is not finite",
                course.id
            )));
        }
    }

    // Building postings only after all courses are prepared leaves the parallel
    // phase completely read-only. Zero-weight concepts remain in the postings,
    // allowing explicitly listed shared concepts to count even when their
    // numeric contribution is zero.
    let mut postings = vec![Vec::new(); concept_indices.len()];
    for (course_index, course) in courses.iter().enumerate() {
        for &(concept_index, weight) in &course.weighted_concepts {
            postings[concept_index].push((course_index, weight));
        }
    }

    Ok(PreparedInput {
        courses,
        postings,
        course_indices,
    })
}

/// Source resolution distinguishes the two output modes. `None` selects every
/// prepared course in input order, while an explicit list selects only those
/// sources and preserves its first-occurrence order. Every requested ID must
/// exist; duplicate requests are coalesced so they cannot duplicate result rows.
fn resolve_sources(
    source_ids: Option<&[String]>,
    course_indices: &HashMap<String, usize>,
    course_count: usize,
) -> PyResult<Vec<usize>> {
    let Some(requested_ids) = source_ids else {
        return Ok((0..course_count).collect());
    };

    let mut sources = Vec::with_capacity(requested_ids.len());
    let mut seen = HashSet::with_capacity(requested_ids.len());
    for source_id in requested_ids {
        let Some(&source_index) = course_indices.get(source_id) else {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "unknown source course ID `{source_id}`"
            )));
        };
        if seen.insert(source_index) {
            sources.push(source_index);
        }
    }
    Ok(sources)
}

/// Best-first ordering is total and deterministic: larger similarities come
/// first, ties use the original target ID in ascending lexical order, and IDs
/// are unique within a source because duplicate course groups were rejected.
/// `total_cmp` is safe here and avoids silently treating an unexpected NaN as a
/// tie, although normal validated inputs produce finite similarities.
fn compare_candidates(left: &Candidate, right: &Candidate, courses: &[PreparedCourse]) -> Ordering {
    right.similarity.total_cmp(&left.similarity).then_with(|| {
        courses[left.target_index]
            .id
            .cmp(&courses[right.target_index].id)
    })
}

/// Python calls this single entry point with grouped `(course_id,
/// [(concept_id, score), ...])` payloads. Alpha powers every score and optional
/// IDF scales that powered weight. Cosine and Tanimoto accumulate shared dot
/// products; weighted Jaccard accumulates pairwise minima. Their denominators
/// respectively use L2 norms, squared L2 norms minus the numerator, and complete
/// weight sums minus the numerator. Returned sums and norms always describe the
/// complete weighted vectors, independent of the selected metric. The shared
/// count is exact because duplicate course-concept pairs were rejected during
/// preparation.
///
/// With no `source_ids`, every course becomes a source. In that full mode,
/// `top_n=None` emits each unordered pair once under the lexical condition
/// `from_course_id < to_course_id`; supplying `top_n` switches to directed
/// rankings and can therefore return both orientations. Explicit source lists
/// are always focused and directed, excluding only self-pairs. Zero-norm source
/// and target vectors never produce rows. Candidates otherwise meet the minimum
/// shared count, skip zero denominators, and satisfy
/// `similarity >= min_similarity`.
///
/// Each Rayon worker allocates dense numerator/count arrays once and clears only
/// touched entries after each source. Directed top-N uses selection before
/// truncation and then restores deterministic score-DESC/ID-ASC output order;
/// untruncated candidate sets are sorted by that same order as well. The outer
/// Rayon collect preserves source order when flattening worker results.
#[pyfunction]
#[pyo3(signature = (courses, source_ids=None, alpha=1.0, min_shared_concepts=1, min_similarity=0.0, top_n=None, metric="cosine", use_idf=false))]
pub fn score_courses(
    courses: Vec<(String, Vec<(String, f64)>)>,
    source_ids: Option<Vec<String>>,
    alpha: f64,
    min_shared_concepts: u32,
    min_similarity: f64,
    top_n: Option<usize>,
    metric: &str,
    use_idf: bool,
) -> PyResult<Vec<ScoredPair>> {
    // Scalar validation happens before indexing or parallel work so malformed
    // calls fail consistently even when the course payload is empty.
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

    let prepared = prepare_input(courses, alpha, use_idf)?;
    let sources = resolve_sources(
        source_ids.as_deref(),
        &prepared.course_indices,
        prepared.courses.len(),
    )?;
    let full_mode = source_ids.is_none();
    let canonical_pairs_only = full_mode && top_n.is_none();
    let course_count = prepared.courses.len();

    // Track actual source completions on stderr rather than displaying a timer
    // disconnected from parallel work. Indicatif serializes updates from workers
    // and automatically suppresses terminal redraws in non-interactive contexts.
    let progress = (!sources.is_empty()).then(|| {
        let bar = ProgressBar::new(sources.len() as u64);
        bar.set_style(
            ProgressStyle::with_template(
                "{spinner:.green} Rust scoring [{elapsed_precise}] [{bar:36.cyan/blue}] {pos}/{len} courses ({percent}%) | {per_sec} | ETA {eta}",
            )
            .expect("the fixed native progress template must be valid"),
        );
        bar
    });

    // map_init gives each Rayon worker one tuple of reusable buffers. The
    // touched list is the reset journal: every nonzero count belongs to exactly
    // one touched target, including zero-valued numerator contributions.
    let rows_by_source = sources.par_iter().map_init(
        || {
            (
                vec![0.0_f64; course_count],
                vec![0_u32; course_count],
                Vec::<usize>::new(),
            )
        },
        |(numerators, shared_counts, touched), &source_index| {
            let source = &prepared.courses[source_index];
            if source.norm == 0.0 || top_n == Some(0) {
                if let Some(bar) = &progress {
                    bar.inc(1);
                }
                return Vec::new();
            }

            // Walk the source sparsely but score targets through dense arrays.
            // Self and zero-norm targets are ignored before touching a target,
            // which keeps both the candidate set and the reset journal minimal.
            for &(concept_index, source_weight) in &source.weighted_concepts {
                for &(target_index, target_weight) in &prepared.postings[concept_index] {
                    // In canonical full mode, reject lower/self targets before
                    // accumulation as well as before output so each unordered pair
                    // contributes work only from its lexically smaller course.
                    if target_index == source_index
                        || prepared.courses[target_index].norm == 0.0
                        || (canonical_pairs_only && source.id >= prepared.courses[target_index].id)
                    {
                        continue;
                    }
                    if shared_counts[target_index] == 0 {
                        touched.push(target_index);
                    }
                    shared_counts[target_index] += 1;
                    numerators[target_index] += match metric {
                        SimilarityMetric::Cosine | SimilarityMetric::Tanimoto => {
                            source_weight * target_weight
                        }
                        SimilarityMetric::WeightedJaccard => source_weight.min(target_weight),
                    };
                }
            }

            // Drain the journal into independent candidates, then restore every
            // dense slot. Only this source's targets need clearing, so buffer
            // reuse costs O(touched) rather than O(all courses) per source.
            let mut candidates = Vec::with_capacity(touched.len());
            for &target_index in touched.iter() {
                let shared_count = shared_counts[target_index];
                let raw_numerator = numerators[target_index];
                shared_counts[target_index] = 0;
                numerators[target_index] = 0.0;

                if shared_count < min_shared_concepts {
                    continue;
                }
                if canonical_pairs_only && source.id >= prepared.courses[target_index].id {
                    continue;
                }

                let target = &prepared.courses[target_index];
                let denominator = match metric {
                    SimilarityMetric::Cosine => source.norm * target.norm,
                    SimilarityMetric::Tanimoto => {
                        source.norm * source.norm + target.norm * target.norm - raw_numerator
                    }
                    SimilarityMetric::WeightedJaccard => {
                        source.weight_sum + target.weight_sum - raw_numerator
                    }
                };
                if denominator > 0.0 {
                    let similarity = raw_numerator / denominator;
                    if similarity >= min_similarity {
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

            // Selecting at index `limit` partitions the best `limit` elements
            // before it, avoiding a full sort solely to discard the tail. The
            // final sort makes both the retained ranking and tie order explicit.
            if let Some(limit) = top_n {
                if candidates.len() > limit {
                    candidates.select_nth_unstable_by(limit, |left, right| {
                        compare_candidates(left, right, &prepared.courses)
                    });
                    candidates.truncate(limit);
                }
            }
            candidates
                .sort_unstable_by(|left, right| compare_candidates(left, right, &prepared.courses));
            if let Some(bar) = &progress {
                bar.inc(1);
            }

            candidates
                .into_iter()
                .map(|candidate| {
                    let target = &prepared.courses[candidate.target_index];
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
    );

    // Flattening after collection keeps per-source ranking independent: a top-N
    // limit applies to each source, never to the combined output list. Close the
    // reporter only after every Rayon result has been collected successfully.
    let result = rows_by_source
        .collect::<Vec<Vec<ScoredPair>>>()
        .into_iter()
        .flatten()
        .collect();
    if let Some(bar) = progress {
        bar.finish_with_message("course scoring complete");
    }
    Ok(result)
}

/// This is the entire native module surface: callers receive `score_courses`,
/// while all indexing, accumulation, and ranking details remain private Rust.
#[pymodule]
fn course_similarity_rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(score_courses, m)?)?;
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

    fn course(id: &str, entries: &[(&str, f64)]) -> (String, Vec<(String, f64)>) {
        (id.to_string(), concepts(entries))
    }

    fn score_cosine(
        courses: Vec<(String, Vec<(String, f64)>)>,
        source_ids: Option<Vec<String>>,
        alpha: f64,
        min_shared_concepts: u32,
        min_similarity: f64,
        top_n: Option<usize>,
    ) -> PyResult<Vec<ScoredPair>> {
        score_courses(
            courses,
            source_ids,
            alpha,
            min_shared_concepts,
            min_similarity,
            top_n,
            "cosine",
            false,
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
            course("A", &[("x", 2.0), ("y", 1.0)]),
            course("B", &[("x", 1.0), ("y", 3.0)]),
        ];

        let rows = score_cosine(input, None, 2.0, 1, 0.0, None).unwrap();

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
            course("A", &[("x", 1.0), ("y", 2.0), ("z", 0.5)]),
            course("B", &[("x", 3.0), ("y", 1.0), ("z", 2.0)]),
        ];
        let scaled = vec![
            course("A", &[("x", 7.0), ("y", 14.0), ("z", 3.5)]),
            course("B", &[("x", 21.0), ("y", 7.0), ("z", 14.0)]),
        ];

        let base_rows = score_cosine(base, None, 1.7, 1, 0.0, None).unwrap();
        let scaled_rows = score_cosine(scaled, None, 1.7, 1, 0.0, None).unwrap();

        assert_eq!(base_rows.len(), 1);
        assert_eq!(scaled_rows.len(), 1);
        assert_eq!(base_rows[0].3, scaled_rows[0].3);
        assert_close(scaled_rows[0].8, base_rows[0].8);
    }

    #[test]
    fn minimum_shared_count_filters_pairs_with_insufficient_overlap() {
        let input = vec![
            course("A", &[("x", 2.0), ("y", 1.0)]),
            course("B", &[("x", 5.0)]),
            course("C", &[("x", 1.0), ("y", 3.0)]),
        ];

        let rows = score_cosine(input, None, 1.0, 2, 0.0, None).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].0.as_str(), rows[0].1.as_str()), ("A", "C"));
        assert_eq!(rows[0].3, 2);
    }

    #[test]
    fn source_validation_rejects_every_unknown_requested_id() {
        let input = vec![course("known", &[("x", 1.0)])];

        let error = score_cosine(input, Some(vec!["missing".to_string()]), 1.0, 1, 0.0, None)
            .expect_err("an unknown source must fail");

        let message = error.to_string();
        assert!(message.contains("unknown source course ID `missing`"));
    }

    #[test]
    fn focused_top_n_is_directed_and_breaks_score_ties_by_target_id() {
        let input = vec![
            course("A", &[("x", 1.0)]),
            course("C", &[("x", 1.0)]),
            course("B", &[("x", 1.0)]),
            course("E", &[("x", 1.0)]),
        ];

        let rows = score_cosine(input, Some(vec!["A".to_string()]), 1.0, 1, 0.0, Some(2)).unwrap();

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
            course("z", &[("x", 1.0)]),
            course("a", &[("x", 1.0)]),
            course("m", &[("x", 1.0)]),
        ];

        let rows = score_cosine(input, None, 1.0, 1, 0.0, None).unwrap();
        let pairs: Vec<(&str, &str)> = rows
            .iter()
            .map(|row| (row.0.as_str(), row.1.as_str()))
            .collect();

        assert_eq!(pairs, vec![("a", "m"), ("a", "z"), ("m", "z")]);
        assert!(rows.iter().all(|row| row.0 < row.1));
    }

    #[test]
    fn full_top_n_can_return_both_directed_orientations() {
        let input = vec![course("B", &[("x", 1.0)]), course("A", &[("x", 1.0)])];

        let rows = score_cosine(input, None, 1.0, 1, 0.0, Some(1)).unwrap();
        let pairs: Vec<(&str, &str)> = rows
            .iter()
            .map(|row| (row.0.as_str(), row.1.as_str()))
            .collect();

        assert_eq!(pairs, vec![("B", "A"), ("A", "B")]);
    }

    #[test]
    fn weighted_jaccard_is_sensitive_to_absolute_confidence() {
        let lower_target = score_courses(
            vec![
                course("A", &[("x", 1.0)]),
                course("B", &[("x", 1.0), ("y", 1.0)]),
            ],
            None,
            1.0,
            1,
            0.0,
            None,
            "weighted_jaccard",
            false,
        )
        .unwrap();
        let higher_target = score_courses(
            vec![
                course("A", &[("x", 1.0)]),
                course("B", &[("x", 2.0), ("y", 2.0)]),
            ],
            None,
            1.0,
            1,
            0.0,
            None,
            "weighted-jaccard",
            false,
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
        let rows = score_courses(
            vec![
                course("A", &[("x", 2.0), ("y", 1.0)]),
                course("B", &[("x", 1.0), ("y", 3.0)]),
            ],
            None,
            2.0,
            1,
            0.0,
            None,
            "tanimoto",
            false,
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
        let rows = score_courses(
            vec![
                course("A", &[("x", 3.0), ("y", 4.0)]),
                course("B", &[("y", 8.0), ("z", 6.0)]),
            ],
            None,
            1.0,
            1,
            0.0,
            None,
            "cosine",
            false,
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
                course("A", &[("common", 1.0), ("rare", 2.0)]),
                course("B", &[("common", 1.0), ("rare", 1.0)]),
                course("C", &[("common", 1.0), ("unique", 1.0)]),
            ]
        };
        let sources = || Some(vec!["A".to_string()]);
        let baseline =
            score_courses(payload(), sources(), 1.0, 1, 0.0, None, "cosine", false).unwrap();
        let idf_rows =
            score_courses(payload(), sources(), 1.0, 1, 0.0, None, "cosine", true).unwrap();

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
        let error = score_courses(Vec::new(), None, 1.0, 1, 0.0, None, "euclidean", false)
            .expect_err("an unknown metric must fail before payload processing");

        let message = error.to_string();
        assert!(message.contains("unknown metric `euclidean`"));
        assert!(message.contains("cosine"));
        assert!(message.contains("weighted_jaccard"));
        assert!(message.contains("tanimoto"));
    }

    #[test]
    fn validation_rejects_duplicate_entries_and_invalid_numeric_arguments() {
        let duplicate = vec![course("A", &[("x", 1.0), ("x", 2.0)])];
        let duplicate_error = score_cosine(duplicate, None, 1.0, 1, 0.0, None)
            .expect_err("duplicate course-concept entries must fail");
        assert!(duplicate_error
            .to_string()
            .contains("duplicate course-concept entry"));

        let negative = vec![course("A", &[("x", -1.0)])];
        assert!(score_cosine(negative, None, 1.0, 1, 0.0, None).is_err());

        let non_finite = vec![course("A", &[("x", f64::NAN)])];
        assert!(score_cosine(non_finite, None, 1.0, 1, 0.0, None).is_err());

        let valid = || vec![course("A", &[("x", 1.0)])];
        assert!(score_cosine(valid(), None, 0.0, 1, 0.0, None).is_err());
        assert!(score_cosine(valid(), None, f64::INFINITY, 1, 0.0, None).is_err());
        assert!(score_cosine(valid(), None, 1.0, 1, -0.1, None).is_err());
    }

    #[test]
    fn zero_norm_courses_are_skipped_without_hiding_other_pairs() {
        let input = vec![
            course("A", &[("x", 1.0)]),
            course("B", &[("x", 0.0)]),
            course("C", &[("x", 2.0)]),
        ];

        let rows = score_cosine(input, None, 1.0, 1, 0.0, None).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].0.as_str(), rows[0].1.as_str()), ("A", "C"));
    }
}
