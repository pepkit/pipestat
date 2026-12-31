import os
from abc import ABC
from collections.abc import Callable
from logging import getLogger
from typing import Any

from ubiquerg import expandpath

from ..const import PKG_NAME, STATUS
from ..exceptions import SchemaError
from ..helpers import force_symlink

_LOGGER = getLogger(PKG_NAME)


class PipestatBackend(ABC):
    """Abstract class representing a pipestat backend."""

    def __init__(self, pipeline_type: str) -> None:
        _LOGGER.debug("Initialize PipestatBackend")
        self.pipeline_type = pipeline_type

    def assert_results_defined(self, results: list[str], pipeline_type: str) -> None:
        """Assert provided list of results is defined in the schema.

        Args:
            results: List of results to check for existence in the schema.
            pipeline_type: "sample" or "project".

        Raises:
            SchemaError: If any of the results is not defined in the schema.
        """
        if pipeline_type == "sample":
            known_results = self.parsed_schema.sample_level_data.keys()
            other_level = "project"
            other_results = self.parsed_schema.project_level_data.keys()
        elif pipeline_type == "project":
            known_results = self.parsed_schema.project_level_data.keys()
            other_level = "sample"
            other_results = self.parsed_schema.sample_level_data.keys()

        if STATUS in results:
            known_results = [STATUS]

        for r in results:
            if r not in known_results:
                hint = ""
                if r in other_results:
                    hint = (
                        f" However, '{r}' IS defined at the {other_level} level. "
                        f"If this pipeline needs to report '{r}', add it to the "
                        f"'{pipeline_type}' section of your output schema."
                    )
                raise SchemaError(
                    f"'{r}' is not a known {pipeline_type}-level result. "
                    f"Known {pipeline_type}-level results are: {list(known_results)}.{hint}"
                )

    def check_result_exists(
        self,
        result_identifier: str,
        record_identifier: str | None = None,
    ) -> bool:
        """Check if the result has been reported.

        Args:
            result_identifier: Name of the result to check.
            record_identifier: Unique identifier of the record. Defaults to None.

        Returns:
            Whether the specified result has been reported for the indicated record in current namespace.
        """
        record_identifier = record_identifier or self.record_identifier

        return (
            len(
                self.list_results(
                    restrict_to=[result_identifier],
                    record_identifier=record_identifier,
                )
            )
            > 0
        )

    def check_record_exists(self, record_identifier: str) -> bool:
        _LOGGER.warning("Not implemented yet for this backend")
        pass

    def count_records(self) -> int:
        _LOGGER.warning("Not implemented yet for this backend")
        pass

    def get_status(self, record_identifier: str) -> str | None:
        _LOGGER.warning("Not implemented yet for this backend")

    def link(self, link_dir: str) -> str:
        """This function creates a link structure such that results are organized by type.

        Args:
            link_dir: Path to desired symlink output directory (does not have to be absolute).

        Returns:
            Absolute path to symlink directory.
        """

        def get_all_paths(
            parent_key: str, result_identifier_value: dict[str, Any]
        ) -> list[tuple[str, str]]:
            """If the result identifier is a complex object which contains nested paths.

            Args:
                parent_key: Parent key name.
                result_identifier_value: Result identifier value to extract paths from.

            Returns:
                List of (key, path) tuples.
            """
            key_value_pairs = []

            for k, v in result_identifier_value.items():
                if isinstance(v, dict):
                    key_value_pairs.extend(get_all_paths(k, v))
                elif k == "path":
                    key_value_pairs.append((parent_key, v))
            return key_value_pairs

        unique_result_identifiers = []

        link_dir = expandpath(link_dir)

        all_records = self.select_records()

        for record in all_records["records"]:
            # result_identifiers = record.keys() #self.select_records(record_identifier=record["record_identifier"])
            for k, v in record.items():
                if isinstance(v, dict):
                    all_paths = get_all_paths(k, v)
                    for path in all_paths:
                        file = os.path.basename(path[1])
                        if k not in unique_result_identifiers:
                            sub_dir_for_type = os.path.join(link_dir, k)
                            unique_result_identifiers.append((k, sub_dir_for_type))
                            try:
                                os.mkdir(sub_dir_for_type)
                            except FileExistsError:
                                pass
                        for subdir in unique_result_identifiers:
                            if k == subdir[0]:
                                target_dir = subdir[1]
                        linkname = os.path.join(
                            target_dir,
                            record["record_identifier"] + "_" + path[0] + "_" + file,
                        )
                        src = os.path.abspath(path[1])
                        src_rel = os.path.relpath(src, os.path.dirname(linkname))
                        force_symlink(src_rel, linkname)

        return link_dir

    def clear_status(
        self, record_identifier: str | None = None, flag_names: list[str] | None = None
    ) -> list[str | None]:
        """Clear status flags (not implemented in abstract backend).

        Args:
            record_identifier: Record identifier. Defaults to None.
            flag_names: Names of flags to clear. Defaults to None.

        Returns:
            Collection of cleared flag names.
        """
        _LOGGER.warning("Not implemented yet for this backend")

    def set_status(
        self,
        status_identifier: str,
        record_identifier: str | None = None,
        job_id: str | None = None,
    ) -> None:
        """Set pipeline status (not implemented in abstract backend).

        Args:
            status_identifier: Status identifier to set.
            record_identifier: Record identifier. Defaults to None.
            job_id: Id of the job that set the status. Defaults to None.
        """
        _LOGGER.warning("Not implemented yet for this backend")

    def get_status_job_id(self, record_identifier: str) -> str | None:
        """Get the job id stored with the current status; None if the backend stores none.

        Args:
            record_identifier: Record identifier.

        Returns:
            The stored job id, or None.
        """
        return None

    def list_results(
        self,
        restrict_to: list[str] | None = None,
        record_identifier: str | None = None,
    ) -> list[str]:
        """List results (not implemented in abstract backend).

        Args:
            restrict_to: Results identifiers to check for.
            record_identifier: Record to check for.

        Returns:
            List of result identifiers.
        """
        _LOGGER.warning("Not implemented yet for this backend")

    def report(
        self,
        values: dict[str, Any],
        record_identifier: str,
        force_overwrite: bool = False,
        result_formatter: Callable | None = None,
        history_enabled: bool = True,
    ) -> list[str] | bool:
        """Report results (not implemented in abstract backend).

        Args:
            values: Dictionary of result-value pairs.
            record_identifier: Record identifier.
            force_overwrite: Whether to overwrite existing results. Defaults to False.
            result_formatter: Function for formatting results. Defaults to None.
            history_enabled: Should history be enabled. Defaults to True.

        Returns:
            Formatted result strings, or False if the results exist and force_overwrite is off.
        """
        _LOGGER.warning("Not implemented yet for this backend")

    def retrieve_distinct(
        self,
        columns: list[str] | None = None,
    ) -> list[Any]:
        """Retrieve distinct values (not implemented in abstract backend).

        Args:
            columns: Columns to retrieve distinct values for. Defaults to None.

        Returns:
            List of distinct values.
        """
        _LOGGER.warning("Not implemented yet for this backend")

    def remove(
        self,
        record_identifier: str | None = None,
        result_identifier: str | None = None,
    ) -> bool:
        """Remove results (not implemented in abstract backend).

        Args:
            record_identifier: Record identifier. Defaults to None.
            result_identifier: Result identifier. Defaults to None.

        Returns:
            Whether removal was successful.
        """
        _LOGGER.warning("Not implemented yet for this backend")

    def remove_record(
        self,
        record_identifier: str | None = None,
        rm_record: bool | None = False,
    ) -> bool:
        """Remove record (not implemented in abstract backend).

        Args:
            record_identifier: Record identifier. Defaults to None.
            rm_record: Whether to remove record. Defaults to False.

        Returns:
            Whether removal was successful.
        """
        _LOGGER.warning("Not implemented yet for this backend")


def select_records(
    self,
    columns: list[str] | None = None,
    filter_conditions: list[dict[str, Any]] | None = None,
    limit: int | None = 1000,
    cursor: int | None = None,
    bool_operator: str | None = "AND",
) -> dict[str, Any]:
    """Select records (not implemented in abstract backend).

    Args:
        columns: Columns to select. Defaults to None.
        filter_conditions: Filter conditions. Defaults to None.
        limit: Maximum number of records to return. Defaults to 1000.
        cursor: Cursor for pagination. Defaults to None.
        bool_operator: Boolean operator for filters. Defaults to "AND".

    Returns:
        Dictionary containing selected records.
    """
    _LOGGER.warning("Not implemented yet for this backend")


def select_distinct(
    self,
    columns: str | list[str],
) -> list[tuple]:
    """Select distinct values (not implemented in abstract backend).

    Args:
        columns: Columns to select distinct values from.

    Returns:
        List of tuples containing distinct values.
    """
    _LOGGER.warning("Not implemented yet for this backend")
