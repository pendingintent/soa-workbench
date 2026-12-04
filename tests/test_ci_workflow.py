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


# Required status checks in the `ci-required-checks` ruleset (#463).
# A PR can't merge into master, feat/pi-version-* or release-* until
# these pass. If the CI matrix changes, update the ruleset in the same
# change, or PRs wait forever for a check that never runs.
REQUIRED_CHECKS = ["Python 3.11", "Python 3.12", "Python 3.13", "Python 3.14"]


def _test_job() -> dict:
    return yaml.safe_load(CI_WORKFLOW.read_text())["jobs"]["test"]


def test_ci_job_names_match_the_required_checks():
    job = _test_job()
    template = job["name"]
    assert template == "Python ${{ matrix.python-version }}"
    versions = job["strategy"]["matrix"]["python-version"]

    names = [
        template.replace("${{ matrix.python-version }}", version)
        for version in versions
    ]

    assert names == REQUIRED_CHECKS


def test_ci_runs_on_every_pull_request_path():
    """A required check that never starts blocks the PR for good, so
    no PR may skip CI because of the files it changes."""
    pull_request = _triggers()["pull_request"] or {}

    assert "paths" not in pull_request
    assert "paths-ignore" not in pull_request
