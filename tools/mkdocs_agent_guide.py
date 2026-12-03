"""Copy the agent guide to the site root as raw Markdown."""

from __future__ import annotations

import shutil
from pathlib import Path

from mkdocs.config.defaults import MkDocsConfig


def copy_agent_guide(root: Path, site_dir: Path) -> None:
    skill = root / "pgqueuer" / ".agents" / "skills" / "pgqueuer" / "SKILL.md"
    shutil.copyfile(skill, site_dir / "agent-guide.md")


def on_post_build(config: MkDocsConfig) -> None:
    copy_agent_guide(Path(config.config_file_path).parent, Path(config.site_dir))
