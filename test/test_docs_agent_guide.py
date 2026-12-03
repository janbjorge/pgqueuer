"""The published site serves the agent guide as raw Markdown."""

from __future__ import annotations

from importlib.resources import files
from pathlib import Path

import pytest


def test_agent_guide_is_published_as_raw_markdown(tmp_path: Path) -> None:
    build = pytest.importorskip("mkdocs.commands.build").build
    load_config = pytest.importorskip("mkdocs.config").load_config
    config = load_config(config_file="mkdocs.yml")
    config.site_dir = str(tmp_path / "site")
    build(config)
    published = Path(config.site_dir) / "agent-guide.md"
    source = Path("pgqueuer/.agents/skills/pgqueuer/SKILL.md")
    assert published.read_bytes() == source.read_bytes()
    assert not (Path(config.site_dir) / "agent-guide" / "index.html").exists()


def test_packaged_agent_skill_has_spec_name() -> None:
    """The package carries the agent skill, and the skill name matches its directory."""
    skill = files("pgqueuer") / ".agents" / "skills" / "pgqueuer" / "SKILL.md"
    frontmatter = skill.read_text(encoding="utf-8").split("---")[1].splitlines()
    assert "name: pgqueuer" in frontmatter
