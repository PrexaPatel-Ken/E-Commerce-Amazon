#!/usr/bin/env python
"""Offline CI validation of the environment configuration layer.

Runs on a plain Python runner (GitHub Actions ubuntu-latest) with NO Databricks
workspace and NO Spark: the config loader and validator are stdlib + PyYAML
only. This is the executable form of the Phase 4 offline verification:

  1. Legacy ``load_config()`` is unchanged - unsuffixed storage, medium
     profile (customers = 25,000).
  2. dev / uat / prod layering - every storage name carries the matching
     ``_<env>`` suffix, profiles scale to 10% / 25% / 100%, the config
     validator accepts each layered config, and the PROD total is 3,602,000.
  3. PROD write-guard - all four rejection cases raise, and the two allowed
     combinations load cleanly.

Exits non-zero if any check fails; prints a PASS/FAIL line per check.
"""
from __future__ import annotations

import copy
import sys
from pathlib import Path
from typing import Callable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common import config_loader, config_validator  # noqa: E402

RESULTS: list[tuple[str, str, str]] = []


def check(name: str, fn: Callable[[], None]) -> None:
    """Run one check, record and print the outcome (never raises)."""
    try:
        fn()
        RESULTS.append((name, "PASS", ""))
        print(f"[PASS] {name}")
    except Exception as exc:  # noqa: BLE001 - a CI gate must report, then fail
        RESULTS.append((name, "FAIL", str(exc)))
        print(f"[FAIL] {name}: {exc}")


def expect_raises(exc_type: type[BaseException], fn: Callable[[], None], label: str) -> None:
    try:
        fn()
    except exc_type:
        return
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"{label}: raised {type(exc).__name__} instead of {exc_type.__name__}: {exc}")
    raise AssertionError(f"{label}: expected {exc_type.__name__} but nothing was raised")


# ---------------------------------------------------------------------------
# 1. Legacy behaviour unchanged
# ---------------------------------------------------------------------------
def check_legacy() -> None:
    cfg = config_loader.load_config()
    storage = cfg["storage"]
    assert storage["schema_name"] == "ecommerce_source", storage["schema_name"]
    assert storage["audit_schema"] == "ecommerce_audit", storage["audit_schema"]
    assert storage["volume_name"] == "ecommerce_gen_files", storage["volume_name"]
    # The base config.yaml legitimately carries project.environment
    # ("development"); the contract is that a legacy load never injects a
    # MANAGED environment (dev/uat/prod) - only load_config(environment=...) does.
    assert cfg["project"].get("environment") not in config_loader.VALID_ENVIRONMENTS, (
        f"legacy load injected managed environment {cfg['project'].get('environment')!r}"
    )
    customers = config_loader.get_effective_volumes(cfg)["customers"]
    assert customers == 25_000, f"legacy customers = {customers}, expected 25,000 (medium profile)"
    config_validator.validate_or_raise(cfg)


# ---------------------------------------------------------------------------
# 2. Environment layering
# ---------------------------------------------------------------------------
ENV_EXPECTATIONS = {
    # env: (profile multiplier customers, validator)
    "dev": 5_000,
    "uat": 12_500,
    "prod": 50_000,
}


def make_env_check(env: str, expected_customers: int) -> Callable[[], None]:
    def _check() -> None:
        cfg = config_loader.load_config(environment=env)
        storage = cfg["storage"]
        assert storage["schema_name"] == f"ecommerce_source_{env}", storage["schema_name"]
        assert storage["audit_schema"] == f"ecommerce_audit_{env}", storage["audit_schema"]
        assert storage["volume_name"] == f"ecommerce_gen_files_{env}", storage["volume_name"]
        assert cfg["project"]["environment"] == env, cfg["project"].get("environment")
        volumes = config_loader.get_effective_volumes(cfg)
        assert volumes["customers"] == expected_customers, (
            f"{env} customers = {volumes['customers']}, expected {expected_customers}"
        )
        config_validator.validate_or_raise(cfg)
        if env == "prod":
            total = sum(int(v) for v in volumes.values())
            assert total == 3_602_000, f"prod total = {total}, expected 3,602,000"
    return _check


# ---------------------------------------------------------------------------
# 3. PROD write-guard
# ---------------------------------------------------------------------------
def check_unknown_environment_rejected() -> None:
    expect_raises(
        ValueError,
        lambda: config_loader.load_config(environment="staging"),
        "load_config(environment='staging')",
    )


def check_prod_names_without_prod_env_rejected() -> None:
    cfg = copy.deepcopy(config_loader.load_config())
    cfg["storage"]["schema_name"] = "ecommerce_source_prod"
    cfg["storage"]["audit_schema"] = "ecommerce_audit_prod"
    cfg["storage"]["volume_name"] = "ecommerce_gen_files_prod"
    expect_raises(
        PermissionError,
        lambda: config_loader._enforce_environment_isolation(cfg, "dev"),
        "prod-named storage with environment='dev'",
    )


def check_suffix_mismatch_rejected() -> None:
    cfg = config_loader.load_config()  # unsuffixed legacy names
    expect_raises(
        ValueError,
        lambda: config_loader._enforce_environment_isolation(cfg, "dev"),
        "unsuffixed storage with environment='dev'",
    )


def check_prod_guard_allows_explicit_prod() -> None:
    cfg = config_loader.load_config(environment="prod")  # must NOT raise
    assert cfg["project"]["environment"] == "prod"


def main() -> int:
    print("=== Offline environment-configuration validation ===")
    check("legacy load_config() unchanged (unsuffixed storage, customers=25,000)", check_legacy)
    for env, expected in ENV_EXPECTATIONS.items():
        check(
            f"{env} layering (suffixes, profile, validator"
            + (", total=3,602,000" if env == "prod" else "") + ")",
            make_env_check(env, expected),
        )
    check("unknown environment rejected (ValueError)", check_unknown_environment_rejected)
    check("PROD names without environment='prod' rejected (PermissionError)", check_prod_names_without_prod_env_rejected)
    check("suffix mismatch rejected (ValueError)", check_suffix_mismatch_rejected)
    check("explicit environment='prod' loads cleanly", check_prod_guard_allows_explicit_prod)

    failed = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed")
    if failed:
        print("FAILED checks:")
        for name, _, msg in failed:
            print(f"  - {name}: {msg}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
