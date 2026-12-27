from pathlib import Path

import pytest
from pydantic import ValidationError

from railyard_airflow.logic import partners

CONFIG = Path(__file__).parents[2] / "dags/config/partners.yaml"


def test_the_real_configuration():
    outbound = partners.load(CONFIG)
    assert [partner.company for partner in outbound.partners] == ["RA", "RB", "RC"]
    assert outbound.calendar.timezone == "Europe/Warsaw"


@pytest.mark.parametrize(
    "wrong", [{"company": "Aurora"}, {"remote_dir": "../etc"}, {"protocol": "http"}, {"cc": "x"}]
)
def test_a_typo_is_noticed(wrong):
    good = {
        "name": "ftp_partner_a",
        "company": "RA",
        "protocol": "ftp",
        "remote_dir": "inbox",
        "contact": "a@b.test",
    }
    partners.Partner(**good)
    with pytest.raises(ValidationError):
        partners.Partner(**(good | wrong))
