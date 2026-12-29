import re

from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.admission.settings import AdmissionSettings
from src.archive.release.validator import validate_source


def valid_id(value: int) -> bool:
    return type(value) is int and value > 0


class AdmissionConfigValidator:
    @staticmethod
    def validate(settings: AdmissionSettings) -> None:
        validate_source(settings.source)

        if (
            not settings.policy_version.strip()
            or not re.fullmatch(r"refs/heads/[a-zA-Z0-9._/-]+", settings.ref)
            or not re.fullmatch("[0-9a-f]{40}", settings.commit_sha)
            or type(settings.max_age_seconds) is not int
            or settings.max_age_seconds <= 0
            or not valid_id(settings.repository_id)
            or not valid_id(settings.workflow_id)
            or not valid_id(settings.environment_id)
        ):
            raise ReleaseAdmissionError("Invalid trusted workflow settings")

        for identities in (settings.preparer_ids, settings.reviewer_ids):
            if (
                not isinstance(identities, frozenset)
                or not identities
                or not all(map(valid_id, identities))
            ):
                raise ReleaseAdmissionError("Invalid release identity list")
