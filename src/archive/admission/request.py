import json
from hashlib import sha256

from adaptix import ExtraForbid, Retort, name_mapping
from adaptix.load_error import LoadError

from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.admission.models import ReleaseDecision, ReviewRequest
from src.archive.release.codec import encode_document
from src.archive.release.models import ReleaseState

_retort = Retort(recipe=[name_mapping(extra_in=ExtraForbid())])


def encode_record(record: ReviewRequest | ReleaseDecision) -> bytes:
    kind = "review_request" if isinstance(record, ReviewRequest) else "release_decision"
    value = {"format_version": 1, "kind": kind, "data": _retort.dump(record)}

    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()


def record_digest(record: ReviewRequest | ReleaseDecision) -> str:
    return sha256(encode_record(record)).hexdigest()


def decode_record[T: (ReviewRequest, ReleaseDecision)](
    raw: bytes, model: type[T], *, expected_digest: str
) -> T:
    if sha256(raw).hexdigest() != expected_digest:
        raise ReleaseAdmissionError("Admission record digest mismatch")

    try:
        value = json.loads(raw.decode("utf-8"))
        record = _retort.load(value["data"], model)

        if encode_record(record) != raw:
            raise ReleaseAdmissionError(
                "Unexpected admission record type, version or encoding"
            )

    except (LoadError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        raise ReleaseAdmissionError("Invalid admission record") from None

    return record


def state_digest(state: ReleaseState) -> str:
    return sha256(encode_document(state)).hexdigest()
