"""CI runs on every pull request, whatever its base (issue #461).

Release work happens on a feature branch that fix PRs target. When
pull_request was limited to master, those PRs ran no CI and each fix
was first tested after it had merged, through the release PR.
"""

from pathlib import Path

import yaml

CI_WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml"


def _triggers() -> dict:
    data = yaml.safe_load(CI_WORKFLOW.read_text())
    # YAML 1.1 reads the bare key `on` as the boolean True.
    return data.get("on", data.get(True))


def test_ci_runs_on_pull_requests_to_every_branch():
    triggers = _triggers()

    assert "pull_request" in triggers
    pull_request = triggers["pull_request"] or {}
    assert "branches" not in pull_request
    assert "branches-ignore" not in pull_request


def test_ci_push_runs_only_on_master():
    """A merge into a feature branch is already tested through its
    release PR; running on push there too would test it twice."""
    assert _triggers()["push"]["branches"] == ["master"]
