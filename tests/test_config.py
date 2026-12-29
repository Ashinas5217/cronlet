"""Tests for YAML configuration loading and schema validation."""

from __future__ import annotations

from pathlib import Path

from cronlet.config import validate_config_file


def test_validate_example_config() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    example = repo_root / "examples" / "schedules.example.yaml"
    cfg, errors = validate_config_file(example)
    assert errors == []
    assert cfg is not None
    assert [t.id for t in cfg.tasks] == ["hello-world", "disk-check", "daily-backup"]


def test_validate_rejects_duplicate_ids_and_conflicting_triggers(tmp_path: Path) -> None:
    bad_yaml = tmp_path / "schedules.yaml"
    bad_yaml.write_text(
        """
version: 1
alerts:
  webhook:
    enabled: true
    format: unknown_fmt
tasks:
  - id: hello-world
    cron: "*/5 * * * *"
    interval: 5m
    command: ["python", "-c", "print('hi')"]
  - id: hello-world
    command: []
""",
        encoding="utf-8",
    )
    cfg, errors = validate_config_file(bad_yaml)
    assert cfg is None
    joined = "\n".join(errors)
    assert "neither 'url' nor 'url_env'" in joined
    assert "alerts.webhook.format" in joined
    assert "either 'cron' or 'interval', not both" in joined
    assert "Duplicate task id: 'hello-world'" in joined
    assert "must be a non-empty string or list" in joined


def test_validate_missing_file_and_bad_yaml(tmp_path: Path) -> None:
    cfg, errors = validate_config_file(tmp_path / "does-not-exist.yaml")
    assert cfg is None
    assert any("not found" in e for e in errors)

    broken = tmp_path / "broken.yaml"
    broken.write_text("version: [\n", encoding="utf-8")
    cfg2, errors2 = validate_config_file(broken)
    assert cfg2 is None
    assert any("Invalid YAML syntax" in e for e in errors2)
