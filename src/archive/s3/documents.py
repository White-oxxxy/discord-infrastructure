from dataclasses import dataclass

from src.archive.exception import ReleaseConflictError
from src.archive.release.codec import document_key, encode_document, verify_document
from src.archive.release.models import Binding, ObjectRef, Plan, Reservation, Result
from src.archive.release.validator import validate_ref
from src.archive.s3.exception import ReleaseWriteUnconfirmedError
from src.archive.s3.objects import ReleaseObjects

type ImmutableDocument = Reservation | Binding | Plan | Result


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseDocuments:
    objects: ReleaseObjects

    async def load[T: ImmutableDocument](
        self, reference: ObjectRef, model: type[T]
    ) -> T:
        validate_ref(reference)
        current = await self.objects.single_version(reference.key)

        if current != reference.version_id:
            raise ReleaseConflictError("Release reference is not the unique version")

        stored = await self.objects.read(reference.key, reference.version_id)

        return verify_document(stored.body, reference, model)

    async def create(self, document: ImmutableDocument) -> ObjectRef:
        if not isinstance(document, (Reservation, Binding, Plan, Result)):
            raise ReleaseConflictError("Expected an immutable release document")

        key = document_key(document)
        body = encode_document(document)
        version = await self.objects.single_version(key)

        if version is None:
            written = await self.objects.put(key, body)
            await self.objects.check_bucket()
            version = await self.objects.single_version(key)

            if version is None:
                raise ReleaseWriteUnconfirmedError("Creation could not be confirmed")

            if written is not None and version != written:
                raise ReleaseConflictError("Version changed after creation")

        stored = await self.objects.read(key, version)

        if stored.body != body:
            raise ReleaseConflictError("Release key already allocated")

        return stored.reference
