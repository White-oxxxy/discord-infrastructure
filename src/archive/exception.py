class ArchiveReleaseError(Exception):
    pass


class InvalidReleaseDocumentError(ArchiveReleaseError):
    pass


class ReleaseConflictError(ArchiveReleaseError):
    pass
