class MiniKVError(Exception):
    """Base error raised by the MiniKV Python client."""

    def __init__(self, message: str, code: str = "INTERNAL_ERROR") -> None:
        super().__init__(message)
        self.code = code


class KeyNotFoundError(MiniKVError):
    pass


class KeyExpiredError(MiniKVError):
    pass


class InvalidRequestError(MiniKVError):
    pass


class InvalidValueError(MiniKVError):
    pass


class AuthenticationError(MiniKVError):
    pass


class StorageError(MiniKVError):
    pass


class MiniKVConnectionError(MiniKVError):
    pass
