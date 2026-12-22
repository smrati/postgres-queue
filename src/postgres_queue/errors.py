from __future__ import annotations


class SqsError(Exception):
    """An error that maps directly to an SQS wire error."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        sender_fault: bool = True,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.sender_fault = sender_fault


class QueueDoesNotExist(SqsError):
    def __init__(self) -> None:
        super().__init__("QueueDoesNotExist", "The specified queue does not exist.")


class QueueNameExists(SqsError):
    def __init__(self) -> None:
        super().__init__(
            "QueueNameExists",
            "A queue already exists with the same name and a different value for an attribute.",
        )


class ReceiptHandleIsInvalid(SqsError):
    def __init__(self) -> None:
        super().__init__(
            "ReceiptHandleIsInvalid",
            "The input receipt handle is invalid or has been superseded.",
        )


class InvalidParameterValue(SqsError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidParameterValue", message)


class InvalidAttributeName(SqsError):
    def __init__(self, name: str) -> None:
        super().__init__("InvalidAttributeName", f"Unknown attribute {name}.")


class InvalidAttributeValue(SqsError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidAttributeValue", message)


class UnsupportedOperation(SqsError):
    def __init__(self, message: str) -> None:
        super().__init__("UnsupportedOperation", message)


class InvalidAction(SqsError):
    def __init__(self, action: str) -> None:
        super().__init__("InvalidAction", f"The action {action} is not valid for this endpoint.")


class InvalidAddress(SqsError):
    def __init__(self) -> None:
        super().__init__("InvalidAddress", "The specified queue URL is not valid for this service.")


class AuthError(SqsError):
    def __init__(self, code: str, message: str, *, status_code: int = 403) -> None:
        super().__init__(code, message, status_code=status_code, sender_fault=True)


class InternalError(SqsError):
    def __init__(
        self, message: str = "We encountered an internal error. Please try again."
    ) -> None:
        super().__init__(
            "InternalError",
            message,
            status_code=500,
            sender_fault=False,
        )
