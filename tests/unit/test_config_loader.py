"""Unit tests: config layering, PROD write-guard, and profile scaling.

Synthetic-dict tests cover the merging and guard semantics in isolation; the
real-file tests read the repo's config/config.yaml + overlays, so they run
wherever the repository is checked out (CI included).
"""
from __future__ import annotations

import pytest

from common import config_loader, config_validator


# ---------------------------------------------------------------------------
# _deep_merge (overlay semantics)
# ---------------------------------------------------------------------------
def test_deep_merge_override_wins_and_recurses():
    base = {"a": 1, "nested": {"x": 1, "y": 2}}
    override = {"a": 9, "nested": {"y": 99, "z": 3}}
    merged = config_loader._deep_merge(base, override)
    assert merged == {"a": 9, "nested": {"x": 1, "y": 99, "z": 3}}


def test_deep_merge_does_not_mutate_inputs():
    base = {"nested": {"x": 1}}
    config_loader._deep_merge(base, {"nested": {"x": 2}})
    assert base == {"nested": {"x": 1}}


# ---------------------------------------------------------------------------
# _enforce_environment_isolation (the PROD write-guard)
# ---------------------------------------------------------------------------
def _storage_config(schema: str, audit: str, volume: str) -> dict:
    return {"storage": {"schema_name": schema, "audit_schema": audit, "volume_name": volume}}


def test_prod_names_blocked_without_explicit_prod_environment():
    cfg = _storage_config("ecommerce_source_prod", "ecommerce_audit", "ecommerce_gen_files")
    with pytest.raises(PermissionError):
        config_loader._enforce_environment_isolation(cfg, None)
    with pytest.raises(PermissionError):
        config_loader._enforce_environment_isolation(cfg, "dev")


def test_prod_names_allowed_only_with_explicit_prod():
    cfg = _storage_config("ecommerce_source_prod", "ecommerce_audit_prod", "ecommerce_gen_files_prod")
    config_loader._enforce_environment_isolation(cfg, "prod")  # must not raise


def test_selected_environment_requires_matching_suffix_on_all_names():
    unsuffixed = _storage_config("ecommerce_source", "ecommerce_audit", "ecommerce_gen_files")
    with pytest.raises(ValueError):
        config_loader._enforce_environment_isolation(unsuffixed, "dev")
    wrong_env = _storage_config("ecommerce_source_uat", "ecommerce_audit_uat", "ecommerce_gen_files_uat")
    with pytest.raises(ValueError):
        config_loader._enforce_environment_isolation(wrong_env, "dev")
    correct = _storage_config("ecommerce_source_dev", "ecommerce_audit_dev", "ecommerce_gen_files_dev")
    config_loader._enforce_environment_isolation(correct, "dev")  # must not raise


def test_legacy_unsuffixed_names_pass_without_environment():
    cfg = _storage_config("ecommerce_source", "ecommerce_audit", "ecommerce_gen_files")
    config_loader._enforce_environment_isolation(cfg, None)  # must not raise


def test_load_config_rejects_unknown_environment():
    with pytest.raises(ValueError):
        config_loader.load_config(environment="staging")


# ---------------------------------------------------------------------------
# get_effective_volumes (execution-profile scaling)
# ---------------------------------------------------------------------------
def _volumes_config(selected: str, profiles: dict, customers: int = 50_000) -> dict:
    return {
        "execution_profiles": {"selected_profile": selected, "profiles": profiles},
        "dataset_volumes": {"customers": customers},
    }


def test_effective_volumes_scale_and_floor():
    volumes = config_loader.get_effective_volumes(_volumes_config("medium", {"medium": 0.5}))
    assert volumes["customers"] == 25_000
    floored = config_loader.get_effective_volumes(_volumes_config("tiny", {"tiny": 0.1}, customers=5))
    assert floored["customers"] == 1  # max(1, round(5 * 0.1))


def test_effective_volumes_reject_bad_profiles():
    with pytest.raises(ValueError):  # selected profile not defined
        config_loader.get_effective_volumes(_volumes_config("ghost", {"medium": 0.5}))
    with pytest.raises(ValueError):  # multiplier above 1
        config_loader.get_effective_volumes(_volumes_config("huge", {"huge": 1.5}))
    with pytest.raises(ValueError):  # multiplier at 0
        config_loader.get_effective_volumes(_volumes_config("zero", {"zero": 0.0}))


# ---------------------------------------------------------------------------
# Real-file layering (config/config.yaml + dev/uat/prod overlays)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "env,suffix,customers",
    [("dev", "_dev", 5_000), ("uat", "_uat", 12_500), ("prod", "_prod", 50_000)],
)
def test_environment_layering_from_repo_config_files(env, suffix, customers):
    cfg = config_loader.load_config(environment=env)
    storage = cfg["storage"]
    assert storage["schema_name"] == f"ecommerce_source{suffix}"
    assert storage["audit_schema"] == f"ecommerce_audit{suffix}"
    assert storage["volume_name"] == f"ecommerce_gen_files{suffix}"
    assert cfg["project"]["environment"] == env
    assert config_loader.get_effective_volumes(cfg)["customers"] == customers
    config_validator.validate_or_raise(cfg)


def test_legacy_default_load_is_unchanged():
    cfg = config_loader.load_config()
    assert cfg["storage"]["schema_name"] == "ecommerce_source"
    assert cfg["storage"]["audit_schema"] == "ecommerce_audit"
    assert cfg["storage"]["volume_name"] == "ecommerce_gen_files"
    # Legacy loads never carry a MANAGED environment (base value is "development")
    assert cfg["project"].get("environment") not in config_loader.VALID_ENVIRONMENTS
    assert config_loader.get_effective_volumes(cfg)["customers"] == 25_000
    config_validator.validate_or_raise(cfg)


# ---------------------------------------------------------------------------
# environment_dir_name (workspace-file checkpoint fallback scoping)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "schema_name, expected",
    [
        ("ecommerce_source_dev", "dev"),
        ("ecommerce_source_uat", "uat"),
        ("ecommerce_source_prod", "prod"),
        ("ecommerce_source", ""),  # legacy: unsuffixed -> base directory
        ("uatshop", ""),  # suffix must be preceded by "_"
        ("ecommerce_source_uat_prod", "prod"),  # last suffix wins
    ],
)
def test_environment_dir_name(schema_name, expected):
    assert config_loader.environment_dir_name(schema_name) == expected


def test_checkpoint_fallback_dirs_are_distinct_per_environment():
    # Incident this prevents (Dec 23 2026): a 25% UAT run resumed from a 10%
    # DEV run's SHARED checkpoint offsets, so only the 60% delta landed in
    # the fresh _uat tables while the audit recorded full UAT totals.
    dirs = {
        config_loader.environment_dir_name(f"ecommerce_source_{env}")
        for env in config_loader.VALID_ENVIRONMENTS
    }
    assert dirs == set(config_loader.VALID_ENVIRONMENTS)
    # The legacy (unsuffixed) name must not collide with any environment dir.
    assert config_loader.environment_dir_name("ecommerce_source") not in dirs
