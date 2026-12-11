# graphregistry/tests/unit_tests/common/test_scoring_backend.py
# Verify native scoring backend defaults, CLI precedence, and fail-fast disk
# destination rules using only in-memory configuration dictionaries.
from __future__ import annotations
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import pytest
from graphregistry.common.config import GlobalConfig
from graphregistry.common.scoring_backend import resolve_scoring_execution
from graphregistry.entrypoints.cli.dependencies import build_rust_scoresmatrix_operations

# Public Function: Construct the minimal global-config surface used by policy resolution.
def _config(scoring=None):
    settings = {} if scoring is None else {'scoring': scoring}
    return SimpleNamespace(settings=settings)

# Public Function: Missing scoring YAML and the shipped defaults preserve memory behavior.
def test_backend_defaults_to_in_memory_without_disk_requirements() -> None:
    policy = resolve_scoring_execution(_config())
    shipped = resolve_scoring_execution(SimpleNamespace(settings=GlobalConfig._load_settings()))
    assert policy.backend == 'in_memory'
    assert shipped.backend == 'in_memory'
    assert shipped.cache_root is None
    assert policy.cache_root is None
    assert policy.cleanup_completed is False
    assert shipped.cleanup_completed is False

# Public Function: Validate cleanup without touching disk and preserve the opt-in value.
@pytest.mark.parametrize('invalid', [None, 0, 1, 'false', 'true'])
def test_cleanup_policy_is_boolean_defaults_safe_and_creates_nothing(invalid, tmp_path) -> None:
    cache_root = tmp_path / 'not-created'
    with pytest.raises(ValueError, match='cleanup_completed'):
        resolve_scoring_execution(_config({
            'backend' : 'disk_backed',
            'disk'    : {'cache_root': str(cache_root), 'cleanup_completed': invalid},
        }))
    policy = resolve_scoring_execution(_config({
        'backend' : 'disk_backed',
        'disk'    : {'cache_root': str(cache_root), 'cleanup_completed': True},
    }))
    assert policy.cleanup_completed is True
    assert not cache_root.exists()

# Public Function: The exact CLI value wins over YAML and disk roots remain absolute paths.
def test_cli_disk_selection_overrides_yaml_and_exposes_cache_root(tmp_path) -> None:
    config = _config({
        'backend' : 'in_memory',
        'disk'    : {'cache_root': str(tmp_path / 'native-cache')},
    })
    configured = resolve_scoring_execution(config)
    overridden = resolve_scoring_execution(config, 'disk_backed')
    assert configured.backend == 'in_memory'
    assert overridden.backend == 'disk_backed'
    assert overridden.cache_root == tmp_path / 'native-cache'

# Public Function: Invalid configured and overriding values fail before corpus wiring.
@pytest.mark.parametrize('backend', ['memory', 'sqlite', '', None, 3])
def test_invalid_backend_values_are_rejected(backend) -> None:
    with pytest.raises(ValueError, match='backend'):
        resolve_scoring_execution(_config({'backend': backend}))

# Public Function: Disk mode requires a usable explicit root and never invents a
# working-directory fallback that could scatter snapshots across deployments.
@pytest.mark.parametrize('cache_root', [None, '', '   ', 'relative/cache'])
def test_disk_backend_rejects_missing_blank_or_relative_cache_root(cache_root) -> None:
    disk = {} if cache_root is None else {'cache_root': cache_root}
    with pytest.raises(ValueError, match='cache_root'):
        resolve_scoring_execution(_config({'backend': 'disk_backed', 'disk': disk}))

# Public Function: Verify dependency construction applies the immutable override to both
# extraction and scoring while leaving default operations in memory.
@patch('graphregistry.entrypoints.cli.dependencies.MySQLRustScoresMatrixRepository')
def test_builder_applies_selected_backend_to_operation_and_router(repository_builder, tmp_path) -> None:
    config = _config({'disk': {'cache_root': str(tmp_path), 'cleanup_completed': True}})
    scores = MagicMock()

    # The override must survive through the operation, router, and repository builder.
    operation = build_rust_scoresmatrix_operations(
        db                = MagicMock(),
        global_config     = config,
        scores_config     = scores,
        execution_backend = 'disk_backed',
        progress_mode     = 'lines',
    )
    assert operation.execution_backend == 'disk_backed'
    assert operation.disk_cache_root == str(tmp_path)
    assert operation.disk_cleanup_completed is True
    assert operation.scorer.backend == 'disk_backed'
    repository_builder.assert_called_once()

# Public Function: Verify an invalid disk root fails before constructing persistence,
# proving no corpus call can be attempted with partially valid configuration.
@patch('graphregistry.entrypoints.cli.dependencies.MySQLRustScoresMatrixRepository')
def test_builder_rejects_invalid_disk_policy_before_repository_construction(repository_builder) -> None:
    with pytest.raises(ValueError, match='cache_root'):
        build_rust_scoresmatrix_operations(
            db            = MagicMock(),
            global_config = _config({'backend': 'disk_backed', 'disk': {'cache_root': 'relative'}}),
            scores_config = MagicMock(),
        )
    repository_builder.assert_not_called()
