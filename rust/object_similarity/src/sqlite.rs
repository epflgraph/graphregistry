//! Build and query exact sparse semantic vectors in an immutable SQLite snapshot.
//! JSONL preparation is incremental and transactional; scoring workers read only
//! one source vector and the postings for its concepts, so neither the corpus nor
//! its inverted index is materialized in process memory.

use super::{
    increment_progress, make_line_progress, make_progress, LineProgress, ProgressMode, ScoredPair,
    SimilarityMetric,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use rayon::prelude::*;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    static METADATA_QUERY_COUNT: Cell<usize> = const { Cell::new(0) };
    static POLICY_COUNT_QUERY_COUNT: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
fn reset_verification_query_counts() {
    METADATA_QUERY_COUNT.with(|count| count.set(0));
    POLICY_COUNT_QUERY_COUNT.with(|count| count.set(0));
}

#[cfg(test)]
fn verification_query_counts() -> (usize, usize) {
    (
        METADATA_QUERY_COUNT.with(Cell::get),
        POLICY_COUNT_QUERY_COUNT.with(Cell::get),
    )
}

const SCHEMA_VERSION: &str = "1";
const INSERT_BATCH: u64 = 10_000;
const SQLITE_CACHE_KIB: i64 = 2048;

/// Convert I/O, SQL, JSON, and consistency failures into useful Python errors.
fn runtime_error(context: impl AsRef<str>, error: impl std::fmt::Display) -> PyErr {
    PyErr::new::<PyRuntimeError, _>(format!("{}: {error}", context.as_ref()))
}

fn value_error(message: impl Into<String>) -> PyErr {
    PyErr::new::<PyValueError, _>(message.into())
}

/// JSON identifiers may be native strings or numbers, matching GraphDB's stream.
/// Containers, booleans, and null never deserialize into this scalar form.
#[derive(Deserialize)]
#[serde(untagged)]
enum JsonIdentifier {
    String(String),
    Number(serde_json::Number),
}

impl JsonIdentifier {
    fn into_string(self) -> String {
        match self {
            Self::String(value) => value,
            Self::Number(value) => value.to_string(),
        }
    }
}

#[derive(Deserialize)]
struct JsonAssociation {
    object_type: JsonIdentifier,
    object_id: JsonIdentifier,
    concept_id: JsonIdentifier,
    score: f64,
}

/// Keep preparation policy independent and cloneable for native verification.
#[derive(Clone)]
struct CorpusPolicy {
    snapshot_id: String,
    object_types: Vec<String>,
    min_concept_score: f64,
    alpha: f64,
    use_idf: bool,
}

impl CorpusPolicy {
    fn new(
        snapshot_id: &str,
        object_types: Vec<String>,
        min_concept_score: f64,
        alpha: f64,
        use_idf: bool,
    ) -> PyResult<Self> {
        if snapshot_id.is_empty() {
            return Err(value_error("snapshot_id must not be empty"));
        }
        if object_types.is_empty() || object_types.iter().any(|value| value.is_empty()) {
            return Err(value_error("object_types must contain nonempty names"));
        }
        if !alpha.is_finite() || alpha <= 0.0 {
            return Err(value_error(format!(
                "alpha must be finite and greater than 0, got {alpha}"
            )));
        }
        if !min_concept_score.is_finite() || min_concept_score < 0.0 {
            return Err(value_error(format!(
                "min_concept_score must be finite and nonnegative, got {min_concept_score}"
            )));
        }
        Ok(Self {
            snapshot_id: snapshot_id.to_string(),
            object_types,
            min_concept_score,
            alpha,
            use_idf,
        })
    }

    fn metadata(&self) -> PyResult<Vec<(String, String)>> {
        Ok(vec![
            ("schema_version".to_string(), SCHEMA_VERSION.to_string()),
            ("state".to_string(), "ready".to_string()),
            ("snapshot_id".to_string(), self.snapshot_id.clone()),
            (
                "object_types".to_string(),
                serde_json::to_string(&self.object_types)
                    .map_err(|error| runtime_error("serialize corpus object types", error))?,
            ),
            (
                "min_concept_score_bits".to_string(),
                format!("{:016x}", self.min_concept_score.to_bits()),
            ),
            (
                "alpha_bits".to_string(),
                format!("{:016x}", self.alpha.to_bits()),
            ),
            (
                "use_idf".to_string(),
                if self.use_idf { "1" } else { "0" }.to_string(),
            ),
        ])
    }
}

/// Construct a read-only worker connection and configure only small local caches.
fn open_read_connection(path: &Path) -> Result<Connection, String> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|error| format!("open SQLite corpus {}: {error}", path.display()))?;
    connection
        .execute_batch(&format!(
            "PRAGMA query_only = ON; PRAGMA cache_size = -{SQLITE_CACHE_KIB}; PRAGMA busy_timeout = 5000;"
        ))
        .map_err(|error| format!("configure SQLite corpus {}: {error}", path.display()))?;
    Ok(connection)
}

fn metadata_value(connection: &Connection, key: &str) -> Result<String, String> {
    #[cfg(test)]
    METADATA_QUERY_COUNT.with(|count| count.set(count.get() + 1));
    connection
        .query_row("SELECT value FROM metadata WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .map_err(|error| format!("read required SQLite metadata `{key}`: {error}"))
}

/// Reject incomplete, foreign, or policy-incompatible snapshots before any scoring.
fn verify_policy(
    connection: &Connection,
    policy: &CorpusPolicy,
    expected_sha256: Option<&str>,
) -> Result<(u64, u64, u64), String> {
    let expected_metadata = policy
        .metadata()
        .map_err(|error| format!("encode scoring policy: {error}"))?;
    for (key, expected) in expected_metadata {
        let actual = metadata_value(connection, &key)?;
        if actual != expected {
            return Err(format!(
                "SQLite corpus metadata mismatch for `{key}`: expected `{expected}`, got `{actual}`"
            ));
        }
    }
    if let Some(expected_sha256) = expected_sha256 {
        let actual = metadata_value(connection, "content_sha256")?;
        if actual != expected_sha256 {
            return Err("SQLite corpus content digest mismatch".to_string());
        }
    }
    #[cfg(test)]
    POLICY_COUNT_QUERY_COUNT.with(|count| count.set(count.get() + 1));
    let association_count: u64 = connection
        .query_row("SELECT COUNT(*) FROM concept_weights", [], |row| row.get(0))
        .map_err(|error| format!("count SQLite associations: {error}"))?;
    #[cfg(test)]
    POLICY_COUNT_QUERY_COUNT.with(|count| count.set(count.get() + 1));
    let object_count: u64 = connection
        .query_row("SELECT COUNT(*) FROM objects", [], |row| row.get(0))
        .map_err(|error| format!("count SQLite objects: {error}"))?;
    let expected_associations: u64 = metadata_value(connection, "association_count")?
        .parse()
        .map_err(|error| format!("invalid association_count metadata: {error}"))?;
    let expected_objects: u64 = metadata_value(connection, "object_count")?
        .parse()
        .map_err(|error| format!("invalid object_count metadata: {error}"))?;
    if association_count != expected_associations || object_count != expected_objects {
        return Err("SQLite corpus row counts do not match its ready manifest".to_string());
    }
    Ok((association_count, object_count, expected_associations))
}

/// Insert a metadata value as part of the final readiness transaction.
fn insert_metadata(transaction: &Transaction<'_>, key: &str, value: &str) -> PyResult<()> {
    transaction
        .execute(
            "INSERT INTO metadata(key, value) VALUES (?1, ?2)",
            params![key, value],
        )
        .map_err(|error| runtime_error(format!("write SQLite metadata `{key}`"), error))?;
    Ok(())
}

fn opaque_object_id(object_type: &str, object_id: &str) -> String {
    format!(
        "{}:{}:{}",
        object_type.chars().count(),
        object_type,
        object_id
    )
}

/// Stream one complete JSONL export into a fresh database, calculate frozen IDF and
/// complete-vector summaries, then publish the finished file with an atomic hard link.
#[pyfunction]
#[pyo3(signature = (jsonl_path, database_path, snapshot_id, object_types, min_concept_score, alpha, use_idf, expected_sha256, expected_association_count, requested_objects))]
pub fn prepare_sqlite_score_corpus(
    jsonl_path: &str,
    database_path: &str,
    snapshot_id: &str,
    object_types: Vec<String>,
    min_concept_score: f64,
    alpha: f64,
    use_idf: bool,
    expected_sha256: &str,
    expected_association_count: u64,
    requested_objects: Vec<(String, String)>,
) -> PyResult<()> {
    let policy = CorpusPolicy::new(snapshot_id, object_types, min_concept_score, alpha, use_idf)?;
    let jsonl_path = Path::new(jsonl_path);
    let database_path = Path::new(database_path);
    if database_path.exists() {
        return Err(value_error(format!(
            "refusing to replace existing SQLite corpus {}",
            database_path.display()
        )));
    }
    let parent = database_path.parent().ok_or_else(|| {
        value_error(format!(
            "SQLite corpus has no parent: {}",
            database_path.display()
        ))
    })?;
    if !parent.is_dir() {
        return Err(value_error(format!(
            "SQLite corpus parent does not exist: {}",
            parent.display()
        )));
    }
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| runtime_error("read system time", error))?
        .as_nanos();
    let file_name = database_path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| value_error("database_path must have a UTF-8 file name"))?;
    let building_path = parent.join(format!(
        ".{file_name}.building-{}-{unique}",
        std::process::id()
    ));

    let result = prepare_inner(
        jsonl_path,
        &building_path,
        &policy,
        expected_sha256,
        expected_association_count,
        &requested_objects,
    );
    if let Err(error) = result {
        let _ = fs::remove_file(&building_path);
        return Err(error);
    }

    // A hard link publishes an already closed, ready database without replacing an
    // existing file. Removing only our private building name leaves one immutable path.
    fs::hard_link(&building_path, database_path)
        .map_err(|error| runtime_error("publish completed SQLite corpus", error))?;
    fs::remove_file(&building_path)
        .map_err(|error| runtime_error("remove SQLite building alias", error))?;
    Ok(())
}

fn prepare_inner(
    jsonl_path: &Path,
    building_path: &Path,
    policy: &CorpusPolicy,
    expected_sha256: &str,
    expected_association_count: u64,
    requested_objects: &[(String, String)],
) -> PyResult<()> {
    // Open the export before creating any database so missing input causes no artifact.
    let input = File::open(jsonl_path).map_err(|error| {
        runtime_error(format!("open JSONL corpus {}", jsonl_path.display()), error)
    })?;
    let mut reader = BufReader::new(input);
    let mut connection = Connection::open(building_path)
        .map_err(|error| runtime_error("create SQLite corpus", error))?;
    connection
        .execute_batch(
            "PRAGMA journal_mode = OFF;
             PRAGMA synchronous = OFF;
             CREATE TABLE metadata (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE TABLE objects (
                 object_idx INTEGER PRIMARY KEY,
                 object_type TEXT NOT NULL,
                 object_id TEXT NOT NULL,
                 object_key TEXT NOT NULL UNIQUE,
                 norm REAL NOT NULL DEFAULT 0,
                 weight_sum REAL NOT NULL DEFAULT 0
             );
             CREATE TABLE concepts (
                 concept_idx INTEGER PRIMARY KEY,
                 concept_id TEXT NOT NULL UNIQUE,
                 document_frequency INTEGER NOT NULL DEFAULT 0,
                 idf REAL NOT NULL DEFAULT 1
             );
             CREATE TABLE concept_weights (
                 concept_idx INTEGER NOT NULL,
                 object_idx INTEGER NOT NULL,
                 powered_score REAL NOT NULL,
                 weight REAL NOT NULL DEFAULT 0,
                 PRIMARY KEY (concept_idx, object_idx),
                 FOREIGN KEY (concept_idx) REFERENCES concepts(concept_idx),
                 FOREIGN KEY (object_idx) REFERENCES objects(object_idx)
             );",
        )
        .map_err(|error| runtime_error("initialize SQLite corpus schema", error))?;

    let mut digest = Sha256::new();
    let mut association_count = 0_u64;
    let mut line_number = 0_u64;
    let mut concepts = HashMap::<String, i64>::new();
    let expected_types: HashSet<&str> = policy.object_types.iter().map(String::as_str).collect();

    // Persist all explicitly requested typed objects even when extraction supplied no
    // qualifying association. They influence IDF's N exactly once, while their zero
    // summaries exclude them as scoring candidates and add no association rows.
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(|error| runtime_error("begin requested-object initialization", error))?;
    for (object_type, object_id) in requested_objects {
        if !expected_types.contains(object_type.as_str()) {
            return Err(value_error(format!(
                "requested object type `{object_type}` is outside the descriptor"
            )));
        }
        let object_key = opaque_object_id(object_type, object_id);
        connection
            .execute(
                "INSERT INTO objects(object_type, object_id, object_key) VALUES (?1, ?2, ?3)
                 ON CONFLICT(object_key) DO NOTHING",
                params![object_type, object_id, object_key],
            )
            .map_err(|error| runtime_error("insert requested typed object", error))?;
    }
    connection
        .execute_batch("COMMIT")
        .map_err(|error| runtime_error("commit requested-object initialization", error))?;

    loop {
        let mut line = String::new();
        let bytes_read = reader
            .read_line(&mut line)
            .map_err(|error| runtime_error("stream JSONL corpus", error))?;
        if bytes_read == 0 {
            break;
        }
        line_number += 1;
        if line.trim().is_empty() {
            return Err(value_error(format!(
                "blank JSONL association at line {line_number}"
            )));
        }
        digest.update(line.as_bytes());
        let association: JsonAssociation = serde_json::from_str(&line).map_err(|error| {
            value_error(format!(
                "invalid JSONL association at line {line_number}: {error}"
            ))
        })?;
        let object_type = association.object_type.into_string();
        let object_id = association.object_id.into_string();
        let concept_id = association.concept_id.into_string();
        let score = association.score;
        if !expected_types.contains(object_type.as_str()) {
            return Err(value_error(format!(
                "object type `{object_type}` at line {line_number} is outside the descriptor"
            )));
        }
        if !score.is_finite() || score < 0.0 {
            return Err(value_error(format!(
                "invalid score at line {line_number}: expected finite nonnegative value, got {score}"
            )));
        }
        let powered_score = score.powf(policy.alpha);
        if !powered_score.is_finite() {
            return Err(value_error(format!(
                "score^alpha is not finite at line {line_number}"
            )));
        }
        if association_count % INSERT_BATCH == 0 {
            connection
                .execute_batch("BEGIN IMMEDIATE")
                .map_err(|error| runtime_error("begin SQLite insert batch", error))?;
        }
        let active = &connection;
        let object_key = opaque_object_id(&object_type, &object_id);
        active
            .execute(
                "INSERT INTO objects(object_type, object_id, object_key) VALUES (?1, ?2, ?3)
                 ON CONFLICT(object_key) DO NOTHING",
                params![object_type, object_id, object_key],
            )
            .map_err(|error| runtime_error("insert typed SQLite object", error))?;
        let object_idx: i64 = active
            .query_row(
                "SELECT object_idx FROM objects WHERE object_key = ?1",
                [&object_key],
                |row| row.get(0),
            )
            .map_err(|error| runtime_error("resolve typed SQLite object", error))?;
        let concept_idx = match concepts.get(&concept_id) {
            Some(value) => *value,
            None => {
                active
                    .execute(
                        "INSERT INTO concepts(concept_id) VALUES (?1)",
                        [&concept_id],
                    )
                    .map_err(|error| runtime_error("insert SQLite concept", error))?;
                let value = active.last_insert_rowid();
                concepts.insert(concept_id.clone(), value);
                value
            }
        };
        active
            .execute(
                "INSERT INTO concept_weights(concept_idx, object_idx, powered_score) VALUES (?1, ?2, ?3)",
                params![concept_idx, object_idx, powered_score],
            )
            .map_err(|error| {
                value_error(format!(
                    "duplicate or invalid object-concept association at line {line_number}: {error}"
                ))
            })?;
        association_count += 1;
        if association_count % INSERT_BATCH == 0 {
            connection
                .execute_batch("COMMIT")
                .map_err(|error| runtime_error("commit SQLite insert batch", error))?;
        }
    }
    if association_count % INSERT_BATCH != 0 {
        connection
            .execute_batch("COMMIT")
            .map_err(|error| runtime_error("commit final SQLite insert batch", error))?;
    }
    if association_count != expected_association_count {
        return Err(value_error(format!(
            "JSONL association count mismatch: expected {expected_association_count}, got {association_count}"
        )));
    }
    let actual_sha256 = format!("{digest:x}", digest = digest.finalize());
    if actual_sha256 != expected_sha256 {
        return Err(value_error(
            "JSONL content digest does not match its descriptor",
        ));
    }

    // Document frequency uses unique object-concept rows and N includes every typed
    // object present in the snapshot, matching the in-memory IDF expression exactly.
    let object_count: u64 = connection
        .query_row("SELECT COUNT(*) FROM objects", [], |row| row.get(0))
        .map_err(|error| runtime_error("count prepared objects", error))?;
    let finalize = connection
        .transaction()
        .map_err(|error| runtime_error("begin SQLite vector finalization", error))?;
    {
        let mut frequencies = finalize
            .prepare("SELECT concept_idx, COUNT(*) FROM concept_weights GROUP BY concept_idx ORDER BY concept_idx")
            .map_err(|error| runtime_error("prepare document frequencies", error))?;
        let rows = frequencies
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, u64>(1)?)))
            .map_err(|error| runtime_error("query document frequencies", error))?;
        for row in rows {
            let (concept_idx, document_frequency) =
                row.map_err(|error| runtime_error("read document frequency", error))?;
            let idf = if policy.use_idf {
                ((object_count as f64 + 1.0) / (document_frequency as f64 + 1.0)).ln()
            } else {
                1.0
            };
            if !idf.is_finite() {
                return Err(value_error(format!(
                    "non-finite IDF for concept {concept_idx}"
                )));
            }
            finalize
                .execute(
                    "UPDATE concepts SET document_frequency = ?2, idf = ?3 WHERE concept_idx = ?1",
                    params![concept_idx, document_frequency, idf],
                )
                .map_err(|error| runtime_error("store concept IDF", error))?;
            finalize
                .execute(
                    "UPDATE concept_weights SET weight = powered_score * ?2 WHERE concept_idx = ?1",
                    params![concept_idx, idf],
                )
                .map_err(|error| runtime_error("apply concept IDF", error))?;
        }
    }

    // Validate every derived weight and summarize each complete source vector. Zero-
    // weight concepts remain rows and therefore still contribute shared-concept support.
    {
        let mut weights = finalize
            .prepare("SELECT weight FROM concept_weights")
            .map_err(|error| runtime_error("prepare weight validation", error))?;
        let rows = weights
            .query_map([], |row| row.get::<_, f64>(0))
            .map_err(|error| runtime_error("query derived weights", error))?;
        for row in rows {
            if !row
                .map_err(|error| runtime_error("read derived weight", error))?
                .is_finite()
            {
                return Err(value_error("IDF-adjusted weight is not finite"));
            }
        }
    }
    {
        let mut summaries = finalize
            .prepare("SELECT object_idx, SUM(weight * weight), SUM(weight) FROM concept_weights GROUP BY object_idx ORDER BY object_idx")
            .map_err(|error| runtime_error("prepare complete-vector summaries", error))?;
        let rows = summaries
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, f64>(1)?,
                    row.get::<_, f64>(2)?,
                ))
            })
            .map_err(|error| runtime_error("query complete-vector summaries", error))?;
        for row in rows {
            let (object_idx, squared_norm, weight_sum) =
                row.map_err(|error| runtime_error("read vector summary", error))?;
            let norm = squared_norm.sqrt();
            if !norm.is_finite() || !weight_sum.is_finite() {
                return Err(value_error(format!(
                    "non-finite vector summary for object {object_idx}"
                )));
            }
            finalize
                .execute(
                    "UPDATE objects SET norm = ?2, weight_sum = ?3 WHERE object_idx = ?1",
                    params![object_idx, norm, weight_sum],
                )
                .map_err(|error| runtime_error("store vector summary", error))?;
        }
    }

    finalize
        .execute_batch(
            "CREATE INDEX idx_weights_object_concept ON concept_weights(object_idx, concept_idx, weight);
             CREATE INDEX idx_weights_concept_object ON concept_weights(concept_idx, object_idx, weight);
             CREATE INDEX idx_objects_type_id ON objects(object_type, object_id, object_idx);",
        )
        .map_err(|error| runtime_error("index SQLite vectors and postings", error))?;
    for (key, value) in policy.metadata()? {
        insert_metadata(&finalize, &key, &value)?;
    }
    insert_metadata(&finalize, "content_sha256", expected_sha256)?;
    insert_metadata(
        &finalize,
        "requested_objects",
        &serde_json::to_string(requested_objects)
            .map_err(|error| runtime_error("serialize requested objects", error))?,
    )?;
    insert_metadata(
        &finalize,
        "association_count",
        &association_count.to_string(),
    )?;
    insert_metadata(&finalize, "object_count", &object_count.to_string())?;
    finalize
        .commit()
        .map_err(|error| runtime_error("commit SQLite ready manifest", error))?;
    connection
        .close()
        .map_err(|(_connection, error)| runtime_error("close completed SQLite corpus", error))?;
    Ok(())
}

#[derive(Clone)]
struct SourceObject {
    object_idx: Option<i64>,
    id: String,
    object_id: String,
    norm: f64,
    weight_sum: f64,
}

impl SourceObject {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            object_idx: Some(row.get(0)?),
            id: row.get(1)?,
            object_id: row.get(2)?,
            norm: row.get(3)?,
            weight_sum: row.get(4)?,
        })
    }
}

#[derive(Clone)]
struct DiskPolicy {
    corpus: CorpusPolicy,
    expected_sha256: String,
    database_path: PathBuf,
}

impl DiskPolicy {
    fn open_read(&self) -> Result<Connection, String> {
        open_read_connection(&self.database_path)
    }
}

struct Candidate {
    target_id: String,
    raw_numerator: f64,
    shared_count: u32,
    target_norm: f64,
    target_weight_sum: f64,
    similarity: f64,
}

fn compare_candidates(left: &Candidate, right: &Candidate) -> Ordering {
    right
        .similarity
        .total_cmp(&left.similarity)
        .then_with(|| left.target_id.cmp(&right.target_id))
}

struct Accumulator {
    target_id: String,
    target_norm: f64,
    target_weight_sum: f64,
    numerator: f64,
    shared_count: u32,
}

/// Score one source with only its own vector and the touched target rows in memory.
fn score_source(
    connection: &Connection,
    source: &SourceObject,
    metric: SimilarityMetric,
    min_shared_concepts: u32,
    min_similarity: f64,
    top_n: Option<usize>,
    canonical_pairs_only: bool,
    target_object_type: Option<&str>,
) -> Result<Vec<ScoredPair>, String> {
    let Some(source_index) = source.object_idx else {
        return Ok(Vec::new());
    };
    if source.norm == 0.0 || top_n == Some(0) {
        return Ok(Vec::new());
    }
    if !source.norm.is_finite() || !source.weight_sum.is_finite() {
        return Err(format!("non-finite source summary for `{}`", source.id));
    }

    let source_weights = {
        let mut statement = connection
            .prepare_cached("SELECT concept_idx, weight FROM concept_weights WHERE object_idx = ?1 ORDER BY concept_idx")
            .map_err(|error| format!("prepare source vector query: {error}"))?;
        let rows = statement
            .query_map([source_index], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?))
            })
            .map_err(|error| format!("query source vector: {error}"))?;
        let mut weights = Vec::new();
        for row in rows {
            let (concept_idx, weight) =
                row.map_err(|error| format!("read source vector: {error}"))?;
            if !weight.is_finite() {
                return Err(format!("non-finite source weight for `{}`", source.id));
            }
            weights.push((concept_idx, weight));
        }
        weights
    };

    let mut targets = HashMap::<i64, Accumulator>::new();
    for (concept_idx, source_weight) in source_weights {
        let postings_query = if target_object_type.is_some() {
            "SELECT weights.object_idx, weights.weight, objects.object_key, objects.norm, objects.weight_sum
             FROM concept_weights AS weights
             JOIN objects ON objects.object_idx = weights.object_idx
             WHERE weights.concept_idx = ?1 AND objects.object_type = ?2
             ORDER BY weights.object_idx"
        } else {
            "SELECT weights.object_idx, weights.weight, objects.object_key, objects.norm, objects.weight_sum
             FROM concept_weights AS weights
             JOIN objects ON objects.object_idx = weights.object_idx
             WHERE weights.concept_idx = ?1
             ORDER BY weights.object_idx"
        };
        let mut statement = connection
            .prepare_cached(postings_query)
            .map_err(|error| format!("prepare concept postings query: {error}"))?;
        let map_posting = |row: &rusqlite::Row<'_>| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, f64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, f64>(3)?,
                row.get::<_, f64>(4)?,
            ))
        };
        let postings = match target_object_type {
            Some(target_type) => {
                statement.query_map(params![concept_idx, target_type], map_posting)
            }
            None => statement.query_map([concept_idx], map_posting),
        }
        .map_err(|error| format!("query concept postings: {error}"))?;
        for posting in postings {
            let (target_index, target_weight, target_id, target_norm, target_weight_sum) =
                posting.map_err(|error| format!("read concept posting: {error}"))?;
            if target_index == source_index
                || target_norm == 0.0
                || (canonical_pairs_only && source.id >= target_id)
            {
                continue;
            }
            if !target_weight.is_finite()
                || !target_norm.is_finite()
                || !target_weight_sum.is_finite()
            {
                return Err(format!("non-finite target summary for `{target_id}`"));
            }
            let entry = targets.entry(target_index).or_insert_with(|| Accumulator {
                target_id,
                target_norm,
                target_weight_sum,
                numerator: 0.0,
                shared_count: 0,
            });
            entry.shared_count += 1;
            entry.numerator += match metric {
                SimilarityMetric::Cosine | SimilarityMetric::Tanimoto => {
                    source_weight * target_weight
                }
                SimilarityMetric::WeightedJaccard => source_weight.min(target_weight),
            };
        }
    }

    let mut candidates = Vec::with_capacity(targets.len());
    for (_target_index, target) in targets {
        if target.shared_count < min_shared_concepts {
            continue;
        }
        let denominator = match metric {
            SimilarityMetric::Cosine => source.norm * target.target_norm,
            SimilarityMetric::Tanimoto => {
                source.norm * source.norm + target.target_norm * target.target_norm
                    - target.numerator
            }
            SimilarityMetric::WeightedJaccard => {
                source.weight_sum + target.target_weight_sum - target.numerator
            }
        };
        if denominator.is_finite() && denominator > 0.0 {
            let similarity = target.numerator / denominator;
            if similarity.is_finite() && similarity >= min_similarity {
                candidates.push(Candidate {
                    target_id: target.target_id,
                    raw_numerator: target.numerator,
                    shared_count: target.shared_count,
                    target_norm: target.target_norm,
                    target_weight_sum: target.target_weight_sum,
                    similarity,
                });
            }
        }
    }
    if let Some(limit) = top_n {
        if candidates.len() > limit {
            candidates.select_nth_unstable_by(limit, compare_candidates);
            candidates.truncate(limit);
        }
    }
    candidates.sort_unstable_by(compare_candidates);
    Ok(candidates
        .into_iter()
        .map(|candidate| {
            (
                source.id.clone(),
                candidate.target_id,
                candidate.raw_numerator,
                candidate.shared_count,
                source.norm,
                candidate.target_norm,
                source.weight_sum,
                candidate.target_weight_sum,
                candidate.similarity,
            )
        })
        .collect())
}

fn load_source_batch(
    connection: &Connection,
    source_object_type: &str,
    continuation: Option<(&str, &str)>,
    batch_size: usize,
) -> Result<Vec<SourceObject>, String> {
    let query = if continuation.is_some() {
        "SELECT object_idx, object_key, object_id, norm, weight_sum FROM objects
         WHERE object_type = ?1
           AND (object_id > ?2 OR (object_id = ?2 AND object_key > ?3))
         ORDER BY object_id, object_key LIMIT ?4"
    } else {
        "SELECT object_idx, object_key, object_id, norm, weight_sum FROM objects
         WHERE object_type = ?1 ORDER BY object_id, object_key LIMIT ?2"
    };
    let mut statement = connection
        .prepare_cached(query)
        .map_err(|error| format!("prepare SQLite source cursor: {error}"))?;
    let rows = match continuation {
        Some((last_id, last_key)) => statement.query_map(
            params![source_object_type, last_id, last_key, batch_size as u64],
            SourceObject::from_row,
        ),
        None => statement.query_map(
            params![source_object_type, batch_size as u64],
            SourceObject::from_row,
        ),
    }
    .map_err(|error| format!("query SQLite source cursor: {error}"))?;
    let mut sources = Vec::with_capacity(batch_size);
    for row in rows {
        sources.push(row.map_err(|error| format!("read SQLite source cursor: {error}"))?);
    }
    Ok(sources)
}

/// One iterator owns only policy, an explicit-selection list when supplied, and a
/// global progress cursor. Full selections stay in SQLite until each bounded batch.
#[pyclass]
pub struct SqliteScoreBatchIterator {
    disk: DiskPolicy,
    source_object_type: String,
    target_object_type: Option<String>,
    explicit_sources: Option<Vec<SourceObject>>,
    source_count: usize,
    position: usize,
    continuation: Option<(String, String)>,
    batch_size: usize,
    metric: SimilarityMetric,
    min_shared_concepts: u32,
    min_similarity: f64,
    top_n: Option<usize>,
    canonical_pairs_only: bool,
    progress: Option<indicatif::ProgressBar>,
    line_progress: Option<Mutex<LineProgress>>,
    progress_finished: bool,
}

impl SqliteScoreBatchIterator {
    fn finish_progress(&mut self) {
        if !self.progress_finished {
            if let Some(bar) = &self.progress {
                bar.finish_with_message("object scoring complete");
            }
            self.progress_finished = true;
        }
    }

    fn next_rows(&mut self) -> PyResult<Option<Vec<ScoredPair>>> {
        if self.position == self.source_count {
            self.finish_progress();
            return Ok(None);
        }
        let batch_length = self.batch_size.min(self.source_count - self.position);
        let sources = match &self.explicit_sources {
            Some(sources) => sources[self.position..self.position + batch_length].to_vec(),
            None => {
                let connection = self
                    .disk
                    .open_read()
                    .map_err(|error| runtime_error("open SQLite scoring cursor", error))?;
                load_source_batch(
                    &connection,
                    &self.source_object_type,
                    self.continuation
                        .as_ref()
                        .map(|(id, key)| (id.as_str(), key.as_str())),
                    batch_length,
                )
                .map_err(|error| runtime_error("read SQLite scoring cursor", error))?
            }
        };
        let progress = &self.progress;
        let line_progress = &self.line_progress;
        let source_count = self.source_count;
        let metric = self.metric;
        let min_shared_concepts = self.min_shared_concepts;
        let min_similarity = self.min_similarity;
        let top_n = self.top_n;
        let canonical_pairs_only = self.canonical_pairs_only;
        let target_object_type = self.target_object_type.as_deref();
        let batches: Result<Vec<Vec<ScoredPair>>, PyErr> = sources
            .par_iter()
            .map_init(
                || self.disk.open_read(),
                |connection, source| {
                    let connection = connection
                        .as_ref()
                        .map_err(|error| runtime_error("open SQLite scoring worker", error))?;
                    let rows = score_source(
                        connection,
                        source,
                        metric,
                        min_shared_concepts,
                        min_similarity,
                        top_n,
                        canonical_pairs_only,
                        target_object_type,
                    )
                    .map_err(|error| runtime_error("score SQLite source", error))?;
                    increment_progress(progress.as_ref(), line_progress.as_ref(), source_count);
                    Ok(rows)
                },
            )
            .collect();
        let rows = batches?.into_iter().flatten().collect();
        if self.explicit_sources.is_none() {
            self.continuation = sources
                .last()
                .map(|source| (source.object_id.clone(), source.id.clone()));
        }
        self.position += batch_length;
        if self.position == self.source_count {
            self.finish_progress();
        }
        Ok(Some(rows))
    }
}

#[pymethods]
impl SqliteScoreBatchIterator {
    #[new]
    #[pyo3(signature = (database_path, source_ids, snapshot_id, object_types, min_concept_score, alpha, use_idf=true, source_object_type="Course", directed=false, min_shared_concepts=1, min_similarity=0.0, top_n=None, metric="cosine", progress_label="objects", batch_size=128, progress_mode="bar", target_object_type=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        database_path: &str,
        source_ids: Option<Vec<String>>,
        snapshot_id: &str,
        object_types: Vec<String>,
        min_concept_score: f64,
        alpha: f64,
        use_idf: bool,
        source_object_type: &str,
        directed: bool,
        min_shared_concepts: u32,
        min_similarity: f64,
        top_n: Option<usize>,
        metric: &str,
        progress_label: &str,
        batch_size: usize,
        progress_mode: &str,
        target_object_type: Option<&str>,
    ) -> PyResult<Self> {
        let corpus =
            CorpusPolicy::new(snapshot_id, object_types, min_concept_score, alpha, use_idf)?;
        if !corpus
            .object_types
            .iter()
            .any(|value| value == source_object_type)
        {
            return Err(value_error(
                "source_object_type is absent from the corpus descriptor",
            ));
        }
        if target_object_type
            .is_some_and(|target| !corpus.object_types.iter().any(|value| value == target))
        {
            return Err(value_error(
                "target_object_type is absent from the corpus descriptor",
            ));
        }
        let metric = SimilarityMetric::parse(metric)?;
        if !min_similarity.is_finite() || min_similarity < 0.0 {
            return Err(value_error(format!(
                "min_similarity must be finite and nonnegative, got {min_similarity}"
            )));
        }
        if batch_size == 0 {
            return Err(value_error("batch_size must be greater than zero"));
        }
        let progress_mode = ProgressMode::parse(progress_mode)?;
        let database_path = PathBuf::from(database_path);
        let connection = open_read_connection(&database_path)
            .map_err(|error| runtime_error("open SQLite corpus", error))?;
        let expected_sha256 = metadata_value(&connection, "content_sha256")
            .map_err(|error| runtime_error("read SQLite content digest", error))?;
        let disk = DiskPolicy {
            corpus,
            expected_sha256,
            database_path,
        };
        verify_policy(&connection, &disk.corpus, Some(&disk.expected_sha256))
            .map_err(|error| runtime_error("validate SQLite corpus", error))?;

        // Explicit sources may be valid empty vectors absent from extraction. Their
        // synthetic zero summaries preserve progress without weakening native errors.
        let explicit_sources = match source_ids {
            Some(ids) => {
                let mut sources = Vec::with_capacity(ids.len());
                let mut seen = HashSet::with_capacity(ids.len());
                for id in ids {
                    if !seen.insert(id.clone()) {
                        continue;
                    }
                    let found = connection
                        .query_row(
                            "SELECT object_idx, object_key, object_id, norm, weight_sum FROM objects WHERE object_key = ?1",
                            [&id],
                            SourceObject::from_row,
                        )
                        .optional()
                        .map_err(|error| runtime_error("resolve explicit SQLite source", error))?;
                    if let Some(source) = &found {
                        if source.id != id || source.object_idx.is_none() {
                            return Err(value_error(
                                "SQLite returned a mismatched source identity",
                            ));
                        }
                    }
                    sources.push(found.unwrap_or(SourceObject {
                        object_idx: None,
                        id,
                        object_id: String::new(),
                        norm: 0.0,
                        weight_sum: 0.0,
                    }));
                }
                Some(sources)
            }
            None => None,
        };
        let source_count = match &explicit_sources {
            Some(sources) => sources.len(),
            None => connection
                .query_row(
                    "SELECT COUNT(*) FROM objects WHERE object_type = ?1",
                    [source_object_type],
                    |row| row.get::<_, usize>(0),
                )
                .map_err(|error| runtime_error("count SQLite sources", error))?,
        };
        let (progress, line_progress) = match progress_mode {
            ProgressMode::Bar => (make_progress(source_count, progress_label)?, None),
            ProgressMode::Lines => (None, make_line_progress(source_count, progress_label)?),
        };
        Ok(Self {
            disk,
            source_object_type: source_object_type.to_string(),
            target_object_type: target_object_type.map(str::to_string),
            explicit_sources,
            source_count,
            position: 0,
            continuation: None,
            batch_size,
            metric,
            min_shared_concepts,
            min_similarity,
            top_n,
            canonical_pairs_only: !directed && top_n.is_none(),
            progress,
            line_progress,
            progress_finished: false,
        })
    }

    /// Return one completed source batch, or Python None after stable exhaustion.
    fn __next__(&mut self, py: Python<'_>) -> PyResult<PyObject> {
        Ok(self.next_rows()?.into_pyobject(py)?.unbind())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn fixture_directory(label: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "graph-registry-sqlite-test-{label}-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        path
    }

    fn write_jsonl(run: &Path, records: &[serde_json::Value]) -> (PathBuf, String, u64) {
        let mut payload = String::new();
        for record in records {
            payload.push_str(&serde_json::to_string(record).unwrap());
            payload.push('\n');
        }
        let path = run.join("associations.jsonl");
        let mut output = File::create(&path).unwrap();
        output.write_all(payload.as_bytes()).unwrap();
        output.sync_all().unwrap();
        let digest = format!("{:x}", Sha256::digest(payload.as_bytes()));
        (path, digest, records.len() as u64)
    }

    fn prepare_fixture(
        run: &Path,
        jsonl_path: &Path,
        digest: &str,
        count: u64,
        use_idf: bool,
    ) -> PathBuf {
        let database_path = run.join("scores.sqlite3");
        prepare_sqlite_score_corpus(
            jsonl_path.to_str().unwrap(),
            database_path.to_str().unwrap(),
            "fixture",
            vec!["Course".to_string()],
            0.1,
            1.25,
            use_idf,
            digest,
            count,
            Vec::new(),
        )
        .unwrap();
        database_path
    }

    #[test]
    fn sqlite_metrics_match_prepared_in_memory_scoring() {
        let objects = vec![
            (
                "6:Course:A".to_string(),
                vec![("x".to_string(), 2.0), ("y".to_string(), 1.0)],
            ),
            (
                "6:Course:B".to_string(),
                vec![("x".to_string(), 1.0), ("y".to_string(), 3.0)],
            ),
        ];
        for metric in ["cosine", "weighted_jaccard", "tanimoto"] {
            for use_idf in [false, true] {
                let run = fixture_directory(metric);
                let records = vec![
                    serde_json::json!({"object_type": "Course", "object_id": "A", "concept_id": "x", "score": 2.0}),
                    serde_json::json!({"object_type": "Course", "object_id": "A", "concept_id": "y", "score": 1.0}),
                    serde_json::json!({"object_type": "Course", "object_id": "B", "concept_id": "x", "score": 1.0}),
                    serde_json::json!({"object_type": "Course", "object_id": "B", "concept_id": "y", "score": 3.0}),
                ];
                let (jsonl_path, digest, count) = write_jsonl(&run, &records);
                let database_path = prepare_fixture(&run, &jsonl_path, &digest, count, use_idf);
                let mut iterator = SqliteScoreBatchIterator::new(
                    database_path.to_str().unwrap(),
                    Some(vec!["6:Course:A".to_string()]),
                    "fixture",
                    vec!["Course".to_string()],
                    0.1,
                    1.25,
                    use_idf,
                    "Course",
                    true,
                    1,
                    0.0,
                    None,
                    metric,
                    "objects",
                    1,
                    "bar",
                    None,
                )
                .unwrap();
                let expected = super::super::score_objects(
                    objects.clone(),
                    Some(vec!["6:Course:A".to_string()]),
                    1.25,
                    1,
                    0.0,
                    None,
                    metric,
                    use_idf,
                    "objects",
                    "bar",
                )
                .unwrap();
                let actual = iterator.next_rows().unwrap().unwrap();
                assert_eq!(actual.len(), expected.len());
                for (left, right) in actual.iter().zip(expected.iter()) {
                    assert_eq!((&left.0, &left.1, left.3), (&right.0, &right.1, right.3));
                    for index in [2, 4, 5, 6, 7, 8] {
                        let tolerance = 1e-12 * right_index_value(right, index).abs().max(1.0);
                        assert!(
                            (left_index_value(left, index) - right_index_value(right, index)).abs()
                                <= tolerance
                        );
                    }
                }
                assert!(iterator.next_rows().unwrap().is_none());
                fs::remove_dir_all(run).unwrap();
            }
        }
    }

    fn left_index_value(row: &ScoredPair, index: usize) -> f64 {
        match index {
            2 => row.2,
            4 => row.4,
            5 => row.5,
            6 => row.6,
            7 => row.7,
            8 => row.8,
            _ => unreachable!(),
        }
    }

    fn right_index_value(row: &ScoredPair, index: usize) -> f64 {
        left_index_value(row, index)
    }

    #[test]
    fn full_keyset_batches_validate_once_and_visit_sources_in_order() {
        let run = fixture_directory("keyset");
        let records = (0..13)
            .map(|index| {
                serde_json::json!({
                    "object_type": "Course",
                    "object_id": format!("object-{index:02}"),
                    "concept_id": "x",
                    "score": 1.0,
                })
            })
            .collect::<Vec<_>>();
        let (jsonl_path, digest, count) = write_jsonl(&run, &records);
        let database_path = prepare_fixture(&run, &jsonl_path, &digest, count, false);
        reset_verification_query_counts();
        let mut iterator = SqliteScoreBatchIterator::new(
            database_path.to_str().unwrap(),
            None,
            "fixture",
            vec!["Course".to_string()],
            0.1,
            1.25,
            false,
            "Course",
            true,
            1,
            0.0,
            None,
            "cosine",
            "objects",
            3,
            "bar",
            None,
        )
        .unwrap();
        let construction_counts = verification_query_counts();
        assert_eq!(construction_counts.1, 2);
        assert!(construction_counts.0 > 0);

        let expected_sources = (0..13)
            .map(|index| format!("6:Course:object-{index:02}"))
            .collect::<Vec<_>>();
        let mut actual_sources = Vec::new();
        let mut batch_count = 0;
        while let Some(rows) = iterator.next_rows().unwrap() {
            batch_count += 1;
            let mut batch_sources = Vec::new();
            for row in rows {
                if batch_sources.last() != Some(&row.0) {
                    batch_sources.push(row.0);
                }
            }
            actual_sources.extend(batch_sources);
            assert_eq!(verification_query_counts(), construction_counts);
        }
        assert_eq!(batch_count, 5);
        assert_eq!(actual_sources, expected_sources);
        assert_eq!(verification_query_counts(), construction_counts);
        fs::remove_dir_all(run).unwrap();
    }

    #[test]
    fn cross_type_target_filter_applies_before_native_top_n() {
        let run = fixture_directory("cross-target");
        let mut records = (0..12)
            .map(|index| {
                serde_json::json!({
                    "object_type": "Person",
                    "object_id": format!("P{index:02}"),
                    "concept_id": "x",
                    "score": 4.0,
                })
            })
            .collect::<Vec<_>>();
        records.push(serde_json::json!({"object_type": "Person", "object_id": "P", "concept_id": "x", "score": 1.0}));
        records.push(serde_json::json!({"object_type": "C", "object_id": "X", "concept_id": "x", "score": 100.0}));
        records.push(serde_json::json!({"object_type": "Course", "object_id": "C", "concept_id": "x", "score": 0.0001}));
        records.push(serde_json::json!({"object_type": "CourseExtra", "object_id": "X", "concept_id": "x", "score": 100.0}));
        let (jsonl_path, digest, count) = write_jsonl(&run, &records);
        let database_path = run.join("scores.sqlite3");
        prepare_sqlite_score_corpus(
            jsonl_path.to_str().unwrap(),
            database_path.to_str().unwrap(),
            "fixture",
            vec![
                "C".to_string(),
                "Course".to_string(),
                "CourseExtra".to_string(),
                "Person".to_string(),
            ],
            0.1,
            1.25,
            false,
            &digest,
            count,
            Vec::new(),
        )
        .unwrap();
        let mut iterator = SqliteScoreBatchIterator::new(
            database_path.to_str().unwrap(),
            Some(vec!["6:Person:P".to_string()]),
            "fixture",
            vec![
                "C".to_string(),
                "Course".to_string(),
                "CourseExtra".to_string(),
                "Person".to_string(),
            ],
            0.1,
            1.25,
            false,
            "Person",
            true,
            1,
            0.0,
            Some(1),
            "cosine",
            "objects",
            1,
            "bar",
            Some("Course"),
        )
        .unwrap();

        let rows = iterator.next_rows().unwrap().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "6:Course:C");
        assert!(iterator.next_rows().unwrap().is_none());
        fs::remove_dir_all(run).unwrap();
    }

    #[test]
    fn duplicate_fixture_never_publishes_a_database() {
        let run = fixture_directory("duplicate");
        let record = serde_json::json!({"object_type": "Course", "object_id": 42, "concept_id": "x", "score": 1.0});
        let (jsonl_path, digest, _) = write_jsonl(&run, &[record.clone(), record]);
        let database_path = run.join("scores.sqlite3");
        let result = prepare_sqlite_score_corpus(
            jsonl_path.to_str().unwrap(),
            database_path.to_str().unwrap(),
            "duplicate",
            vec!["Course".to_string()],
            0.1,
            1.25,
            false,
            &digest,
            2,
            Vec::new(),
        );
        assert!(result.is_err());
        assert!(!database_path.exists());
        fs::remove_dir_all(run).unwrap();
    }
}
