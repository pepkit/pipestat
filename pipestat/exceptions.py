"""Package exception types."""

from collections.abc import Iterable
from typing import Any

from .const import CLASSES_BY_TYPE, ENV_VARS

__all__ = [
    "InvalidTypeError",
    "IncompatibleClassError",
    "NoBackendSpecifiedError",
    "PipestatError",
    "PipestatDatabaseError",
    "MissingConfigDataError",
    "SchemaError",
    "SchemaNotFoundError",
    "PipestatDataError",
    "UnrecognizedStatusError",
    "RecordNotFoundError",
    "PipelineTypeNotSuppliedError",
    "InvalidTimeFormatError",
    "PipestatDependencyError",
    "ColumnNotFoundError",
    "SchemaValidationErrorDuringReport",
    "PipestatPEPHubError",
    "PipestatSummarizeError",
]


class PipestatError(Exception):
    """Base exception type for this package."""


class RecordNotFoundError(PipestatError, LookupError):
    """The requested record or result is not stored."""

    def __init__(self, msg: str) -> None:
        super(RecordNotFoundError, self).__init__(msg)


class ColumnNotFoundError(PipestatError, LookupError):
    """A specified attribute (column) is not in the table or schema."""

    def __init__(self, msg: str) -> None:
        super(ColumnNotFoundError, self).__init__(msg)


class PipelineTypeNotSuppliedError(PipestatError, LookupError):
    """No pipeline type ('sample' or 'project') was given or could be determined."""

    def __init__(self, msg: str) -> None:
        super(PipelineTypeNotSuppliedError, self).__init__(msg)


class NoBackendSpecifiedError(PipestatError):
    """No backend was specified or could be determined."""

    def __init__(self, msg: str | None = None) -> None:
        if msg is None:
            msg = (
                "No storage backend specified. Pass one of:\n"
                "  - results_file_path='results.yaml' for YAML file backend\n"
                "  - config_file='pipestat_config.yaml' with a 'database' section for DB backend\n"
                "  - pephub_path='namespace/project:sample' for PEPhub backend\n"
                "These can also be set via environment variables: "
                "PIPESTAT_RESULTS_FILE, PIPESTAT_CONFIG"
            )
        super().__init__(msg)


class SchemaError(PipestatError):
    """Schema error."""

    def __init__(self, msg: str) -> None:
        super(SchemaError, self).__init__(msg)


class SchemaNotFoundError(SchemaError):
    """Schema not found error."""

    def __init__(self, msg: str, cli: bool = False) -> None:
        txt = f"Results schema not found. {msg}. "
        txt += (
            "It needs to be supplied as an CLI argument"
            if cli
            else "It needs to be supplied to the object constructor"
        )
        txt += f" or via '{ENV_VARS['schema']}' environment variable."
        super(SchemaNotFoundError, self).__init__(txt)


class SchemaValidationErrorDuringReport(SchemaError):
    """Adds clarity to JSON schema validation errors by providing additional information to error message."""

    def __init__(
        self, msg: str, record_identifier: str, result_identifier: str, result: Any
    ) -> None:
        txt = msg  # original schema validation error
        txt += f"\nRecord identifier {record_identifier} \nResult_identifier {result_identifier} \nReported result: {result}"
        super(SchemaValidationErrorDuringReport, self).__init__(txt)


class MissingConfigDataError(PipestatError):
    """Exception for invalid config file."""

    def __init__(self, msg: str) -> None:
        spacing = " " if msg[-1] in ["?", ".", "\n"] else "; "
        suggest = "For config format documentation please see: http://pipestat.databio.org/en/latest/db_config/"
        super(MissingConfigDataError, self).__init__(msg + spacing + suggest)


class PipestatStartupError(PipestatError):
    """Data error for local data associated with file backend."""

    def __init__(self, msg: str) -> None:
        super(PipestatStartupError, self).__init__(msg)


class PipestatDataError(PipestatError):
    """Data error for local data associated with file backend."""

    def __init__(self, msg: str) -> None:
        super(PipestatDataError, self).__init__(msg)


class PipestatSummarizeError(PipestatError):
    """Error for pipestat summarize."""

    def __init__(self, msg: str) -> None:
        super(PipestatSummarizeError, self).__init__(msg)


class InvalidTimeFormatError(PipestatError):
    """Data error for local data associated with file backend."""

    def __init__(self, msg: str) -> None:
        super(InvalidTimeFormatError, self).__init__(msg)


class PipestatDependencyError(PipestatError):
    """Dependency error."""

    def __init__(self, msg: str) -> None:
        super(PipestatDependencyError, self).__init__(msg)


class PipestatDatabaseError(PipestatError):
    """Database error."""

    def __init__(self, msg: str) -> None:
        super(PipestatDatabaseError, self).__init__(msg)


class PipestatPEPHubError(PipestatError):
    """PEPHub backend error."""

    def __init__(self, msg: str) -> None:
        super(PipestatPEPHubError, self).__init__(msg)


class InvalidTypeError(PipestatError):
    """Type of the reported value is not supported."""

    def __init__(self, type: str) -> None:
        super(InvalidTypeError, self).__init__(
            "'{}' is an invalid type. Only the following types are supported: {}".format(
                type, list(CLASSES_BY_TYPE.keys())
            )
        )


class IncompatibleClassError(PipestatError):
    """Class  of the reported value is not supported."""

    def __init__(self, cls: type, req_cls: type | tuple[type, ...], type: str) -> None:
        super(IncompatibleClassError, self).__init__(
            "Incompatible value class for the declared result type ({}). "
            "Required: {}; got: {}".format(type, req_cls, cls)
        )


class UnrecognizedStatusError(PipestatError):
    """Exception for when a value to set as status isn't declared in the active status schema."""

    def __init__(self, status: str, known: Iterable[str] | None = None) -> None:
        self._status = status
        msg = f"Unrecognized status: {status}"
        if known is not None:
            pass
        super(UnrecognizedStatusError, self).__init__(msg)

    @property
    def status(self) -> str:
        return self._status
