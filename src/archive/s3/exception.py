from src.archive.exception import ArchiveReleaseError


class ReleaseStorageError(ArchiveReleaseError):
    pass


class ReleaseUnavailableError(ReleaseStorageError):
    pass


class ReleaseNotFoundError(ReleaseStorageError):
    pass


class ReleaseWriteUnconfirmedError(ReleaseStorageError):
    pass
