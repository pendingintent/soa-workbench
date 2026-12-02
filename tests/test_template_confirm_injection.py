"""Values interpolated into an inline-script attribute are not safe:
Jinja's HTML escaping is undone by the browser before the script runs,
so a quote in a user value (e.g. "x');alert(1);('") breaks out of the
JS string. Confirm messages must come from a data attribute instead."""

import re
from pathlib import Path

TEMPLATES = Path(__file__).resolve().parents[1] / "src/soa_builder/web/templates"

_CONFIRM_WITH_VALUE = re.compile(r"confirm\([^)]*\{\{")


def test_no_template_interpolates_into_a_confirm_script():
    offenders = [
        f"{path.name}:{number}"
        for path in sorted(TEMPLATES.rglob("*.html"))
        for number, line in enumerate(path.read_text().splitlines(), start=1)
        if _CONFIRM_WITH_VALUE.search(line)
    ]
    assert offenders == []
