from dataclasses import dataclass
from datetime import UTC, datetime

from src.archive.exception import ReleaseConflictError
from src.archive.release.codec import (
    decode_document,
    document_key,
    encode_document,
    state_key,
    verify_reference,
)
from src.archive.release.models import ObjectRef, ReleaseState, Source, WriteOutcome
from src.archive.release.transitions import ReleaseTransitions
from src.archive.s3.documents import ImmutableDocument, ReleaseDocuments
from src.archive.s3.exception import ReleaseNotFoundError, ReleaseWriteUnconfirmedError
from src.archive.s3.models import StoredState
from src.archive.s3.objects import ReleaseObjects
from src.archive.s3.transition import ReleaseTransitionValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class S3ReleaseAdapter:
    objects: ReleaseObjects

    async def create(self, document: ImmutableDocument) -> ObjectRef:
        await self.objects.check_bucket()

        return await ReleaseDocuments(objects=self.objects).create(document)

    async def load[T: ImmutableDocument](
        self, reference: ObjectRef, model: type[T]
    ) -> T:
        await self.objects.check_bucket()

        return await ReleaseDocuments(objects=self.objects).load(reference, model)

    async def current(self, source: Source) -> StoredState:
        await self.objects.check_bucket()
        stored = await self.objects.read(state_key(source))
        state = decode_document(stored.body, ReleaseState)

        if state.source != source:
            raise ReleaseConflictError("Wrong release source")

        return StoredState(reference=stored.reference, etag=stored.etag, state=state)

    async def register(self, initial: ReleaseState) -> StoredState:
        if (
            initial.revision.number != 1
            or initial.candidate is not None
            or (initial.active is not None and initial.active.operation_id is not None)
        ):
            raise ReleaseConflictError("Expected initial source registration")

        key = document_key(initial)
        body = encode_document(initial)
        await self.objects.check_bucket()
        version = await self.objects.single_version(key)

        if version is None:
            version = await self.objects.put(key, body)

        try:
            current = await self.current(initial.source)
        except ReleaseNotFoundError as error:
            raise ReleaseWriteUnconfirmedError("Registration not confirmed") from error

        if (
            encode_document(current.state) != body
            or (version is not None and current.reference.version_id != version)
            or await self.objects.single_version(key) != current.reference.version_id
        ):
            raise ReleaseConflictError("Source already registered")

        return current

    async def advance(
        self, previous: StoredState, intended: ReleaseState
    ) -> StoredState:
        before = previous.state
        verify_reference(before, previous.reference)
        current = await self.current(before.source)
        outcome = ReleaseTransitions.reconcile(before, intended, current.state)

        if outcome == WriteOutcome.APPLIED:
            await self.objects.confirm_update(previous.reference, current.reference)
            return current

        if outcome != WriteOutcome.UNCHANGED or current != previous:
            raise ReleaseConflictError("Stale release state")

        validator = ReleaseTransitionValidator(
            documents=ReleaseDocuments(objects=self.objects)
        )
        await validator.validate(before, intended)
        await self.objects.check_bucket()

        candidate = (
            intended.candidate if intended.active == before.active else before.candidate
        )

        if candidate is not None and datetime.now(UTC) >= candidate.expires_at:
            raise ReleaseConflictError("Release expired")

        version = await self.objects.put(
            previous.reference.key, encode_document(intended), etag=previous.etag
        )
        observed = await self.current(before.source)
        outcome = ReleaseTransitions.reconcile(before, intended, observed.state)

        if outcome == WriteOutcome.UNCHANGED and observed == previous:
            raise ReleaseWriteUnconfirmedError("Transition not confirmed")

        if outcome != WriteOutcome.APPLIED or (
            version is not None and observed.reference.version_id != version
        ):
            raise ReleaseConflictError("Concurrent release transition")

        await self.objects.confirm_update(previous.reference, observed.reference)

        return observed
