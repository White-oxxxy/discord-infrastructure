import json
from hashlib import sha256

from adaptix import ExtraForbid, Retort, name_mapping
from adaptix.load_error import LoadError

from src.archive.exception import InvalidReleaseDocumentError
from src.archive.release.models import (
    Binding,
    Document,
    ObjectRef,
    Plan,
    ReleaseState,
    Reservation,
    Result,
    Source,
)
from src.archive.release.validator import (
    validate_document,
    validate_ref,
    validate_source,
)

_KINDS = {
    Reservation: "reservation",
    Binding: "binding",
    Plan: "plan",
    Result: "result",
    ReleaseState: "state",
}
_retort = Retort(recipe=[name_mapping(extra_in=ExtraForbid())])


def encode_document(document: Document) -> bytes:
    validate_document(document)
    value = {
        "format_version": 1,
        "kind": _KINDS[type(document)],
        "data": _retort.dump(document),
    }

    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode()


def decode_document[T: Document](raw: bytes, model: type[T]) -> T:
    try:
        value = json.loads(raw.decode("utf-8"))
        document = _retort.load(value["data"], model)

        if encode_document(document) != raw:
            raise InvalidReleaseDocumentError(
                "Unexpected document type, version or encoding"
            )

    except (LoadError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        raise InvalidReleaseDocumentError("Malformed release document") from None

    return document


def state_key(source: Source) -> str:
    validate_source(source)

    return f"sources/{source.environment}/{source.name}/state.json"


def document_key(document: Document) -> str:
    validate_document(document)

    match document:
        case Reservation():
            return f"reservations/{document.archive_id}.json"
        case Binding():
            return f"bindings/{document.allocation.release}.json"
        case Plan():
            return f"plans/{document.operation_id}.json"
        case Result():
            return f"results/{document.operation_id}.json"
        case ReleaseState():
            return state_key(document.source)


def verify_reference(document: Document, reference: ObjectRef) -> None:
    validate_ref(reference, document_key(document))

    if sha256(encode_document(document)).hexdigest() != reference.sha256:
        raise InvalidReleaseDocumentError("Document digest mismatch")


def verify_document[T: Document](raw: bytes, reference: ObjectRef, model: type[T]) -> T:
    if sha256(raw).hexdigest() != reference.sha256:
        raise InvalidReleaseDocumentError("Document digest mismatch")

    document = decode_document(raw, model)
    validate_ref(reference, document_key(document))

    return document
