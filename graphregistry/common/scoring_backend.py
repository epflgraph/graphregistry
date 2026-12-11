# graphregistry/common/scoring_backend.py
# Resolve the immutable execution policy for native semantic pair scoring. YAML
# supplies the default while an explicit devtools selection takes precedence; all
# values are validated here before any repository can begin reading a corpus.
from __future__ import annotations
from pathlib import Path
from typing import Literal, NamedTuple

# Native scoring has exactly two implementations. Using one shared literal keeps
# CLI help, configuration validation, and constructor diagnostics consistent.
ExecutionBackend = Literal['in_memory', 'disk_backed']
SUPPORTED_EXECUTION_BACKENDS = ('in_memory', 'disk_backed')

# Hold one validated, run-stable execution choice. The cache root and explicit
# completed-artifact disposal choice are meaningful only for disk-backed runs;
# resolution performs no filesystem work and retains safe defaults for old callers.
#==================#
# Class Definition #
#==================#
class ScoringExecutionPolicy(NamedTuple):
    backend: ExecutionBackend
    cache_root: Path | None = None
    cleanup_completed: bool = False

# Public Function: Select CLI-over-YAML scoring policy without performing corpus
# or filesystem work. Disk runs require a nonblank absolute cache root so their
# artifacts cannot be redirected implicitly into a process-dependent directory.
def resolve_scoring_execution(
    global_config,
    execution_backend: str | None = None,
) -> ScoringExecutionPolicy:
    # Preserve missing-section compatibility while allowing the command line to
    # override even a valid configured backend; unsupported values fail verbatim.
    scoring_settings = global_config.settings.get('scoring', {})
    configured_backend = scoring_settings.get('backend', 'in_memory')
    backend = configured_backend if execution_backend is None else execution_backend
    if backend not in SUPPORTED_EXECUTION_BACKENDS:
        raise ValueError(
            f"Invalid scoring execution backend {backend!r}; "
            f"expected one of {SUPPORTED_EXECUTION_BACKENDS}"
        )

    # Validate the opt-in deletion switch even when no run will consume it. Missing
    # YAML remains safe by default, while booleans-as-integers or strings fail fast.
    cleanup_completed = scoring_settings.get('disk', {}).get('cleanup_completed', False)
    if not isinstance(cleanup_completed, bool):
        raise ValueError('scoring.disk.cleanup_completed must be a boolean')

    # In-memory runs retain their old behavior and need no disk destination.
    if backend == 'in_memory':
        return ScoringExecutionPolicy(backend='in_memory', cleanup_completed=cleanup_completed)

    # Validate the disk destination without creating it. Export preparation owns
    # directory creation only after an actual update request reaches that stage.
    cache_root_value = scoring_settings.get('disk', {}).get('cache_root')
    if not isinstance(cache_root_value, str) or not cache_root_value.strip():
        raise ValueError('scoring.disk.cache_root is required for disk_backed execution')
    cache_root = Path(cache_root_value).expanduser()
    if not cache_root.is_absolute():
        raise ValueError('scoring.disk.cache_root must be an absolute path')
    return ScoringExecutionPolicy(
        backend           = 'disk_backed',
        cache_root        = cache_root,
        cleanup_completed = cleanup_completed,
    )
