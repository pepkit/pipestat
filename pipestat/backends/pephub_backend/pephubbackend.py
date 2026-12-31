import copy
from collections.abc import Callable
from logging import getLogger
from typing import Any, Literal

from peppy import pephubclient
from peppy.pephubclient import PEPHubClient, RegistryPath
from ubiquerg import parse_registry_path

from ...backends.abstract import PipestatBackend
from ...const import PKG_NAME, STATUS
from ...exceptions import PipestatPEPHubError, RecordNotFoundError, UnrecognizedStatusError

_LOGGER = getLogger(PKG_NAME)


class PEPHUBBACKEND(PipestatBackend):
    def __init__(
        self,
        record_identifier: str | None = None,
        pephub_path: str | None = None,
        pipeline_name: str | None = None,
        pipeline_type: str | None = None,
        parsed_schema: str | None = None,
        status_schema: dict[str, Any] | None = None,
        result_formatter: Callable | None = None,
    ) -> None:
        """Class representing a PEPHub backend.

        Args:
            record_identifier: Record identifier to report for. This creates a weak bound
                to the record, which can be overridden in this object method calls.
            pephub_path: Registry path to PEP.
            pipeline_name: Name of pipeline associated with result.
            pipeline_type: "sample" or "project".
            parsed_schema: Results output schema.
            status_schema: Status schema, mapping each pipeline status (e.g. 'running') to its definition.
            result_formatter: Function for formatting result.
        """
        super().__init__(pipeline_type)

        self.phc = PEPHubClient()
        self.record_identifier = record_identifier
        self.pephub_path = pephub_path
        self.pipeline_name = pipeline_name
        self.parsed_schema = parsed_schema
        self.status_schema = status_schema
        self.result_formatter = result_formatter

        if pephubclient.is_registry_path(pephub_path):
            _LOGGER.debug("Initialize PEPHub Backend")

            # Deconstruct registry path so that phc can use it to create/update/delete samples
            self.pep_registry = RegistryPath(**parse_registry_path(pephub_path))

            _LOGGER.debug(
                f"Registry namespace: {self.pep_registry.namespace} item: {self.pep_registry.item} tag: {self.pep_registry.tag}"
            )

        else:
            raise PipestatPEPHubError(msg=f"Registry path to PEP is invalid: {pephub_path}")

    def check_record_exists(
        self,
        record_identifier: str,
    ) -> bool:
        """Check if the specified record exists in the table.

        Args:
            record_identifier: Record to check for.

        Returns:
            Whether the record exists in the table.
        """
        query_hit = self.select_records(
            filter_conditions=[
                {
                    "key": "record_identifier",
                    "operator": "eq",
                    "value": record_identifier,
                }
            ]
        )

        return bool(query_hit["records"])

    def count_records(self) -> int:
        """Count rows in a selected table.

        Returns:
            Number of records.
        """
        count = self.select_records()["total_size"]
        return count

    def list_results(
        self,
        restrict_to: list[str] | None = None,
        record_identifier: str | None = None,
    ) -> list[str]:
        """Check if the specified results exist in the table.

        Args:
            restrict_to: Results identifiers to check for.
            record_identifier: Record to check for.

        Returns:
            If no result identifier specified, return all results for the record.
                Results identifiers that exist or an empty list if nothing was found.
        """
        rid = record_identifier
        record = self.select_records(
            filter_conditions=[
                {
                    "key": "record_identifier",
                    "operator": "eq",
                    "value": rid,
                }
            ]
        )
        try:
            record = record["records"][0]
        except IndexError:
            return []

        if restrict_to is None:
            schema_data = (
                self.parsed_schema.project_level_data
                if self.pipeline_type == "project"
                else self.parsed_schema.sample_level_data
            )
            return (
                [key for key in schema_data.keys() if getattr(record, key, None) is not None]
                if record
                else []
            )
        else:
            return [r for r in restrict_to if record.get(r, None) is not None] if record else []

    def remove(
        self,
        record_identifier: str | None = None,
        result_identifier: str | None = None,
    ) -> bool:
        """Remove a result.

        If no result ID specified, the entire record will be removed.

        Args:
            record_identifier: Unique identifier of the record.
            result_identifier: Name of the result to be removed or None
                if the record should be removed.

        Returns:
            Whether the result has been removed.
        """
        record_identifier = record_identifier or self.record_identifier

        if not self.check_record_exists(
            record_identifier=record_identifier,
        ):
            _LOGGER.error(f"Record '{record_identifier}' not found")
            return False

        if result_identifier and not self.check_result_exists(result_identifier, record_identifier):
            _LOGGER.error(f"'{result_identifier}' has not been reported for '{record_identifier}'")
            return False

        if result_identifier:
            values = {result_identifier: ""}
            self.phc.sample.update(
                namespace=self.pep_registry.namespace,
                name=self.pep_registry.item,
                tag=self.pep_registry.tag,
                sample_name=record_identifier,
                sample_dict=values,
            )
            return True
        else:
            self.remove_record(
                record_identifier=record_identifier,
                rm_record=True,
            )
            return True

    def remove_record(
        self,
        record_identifier: str | None = None,
        rm_record: bool | None = False,
    ) -> bool:
        """Remove a record, requires rm_record to be True.

        Args:
            record_identifier: Unique identifier of the record.
            rm_record: Bool for removing record.

        Returns:
            True if the record was removed, False if rm_record is False.

        Raises:
            RecordNotFoundError: If record not found.
        """
        if rm_record:
            self.phc.sample.remove(
                namespace=self.pep_registry.namespace,
                name=self.pep_registry.item,
                tag=self.pep_registry.tag,
                sample_name=record_identifier,
            )
            return True
        else:
            _LOGGER.info(f" rm_record flag False, aborting Removing '{record_identifier}' record")
            return False

    def report(
        self,
        values: dict[str, Any],
        record_identifier: str | None = None,
        force_overwrite: bool = True,
        result_formatter: Callable | None = None,
        history_enabled: bool | None = False,
    ) -> list[str] | bool:
        """Update the value of a result in a current namespace.

        This method overwrites any existing data and creates the required
        hierarchical mapping structure if needed.

        Args:
            values: Dict of results identifiers and values to be reported.
            record_identifier: Unique identifier of the record.
            force_overwrite: Toggles force overwriting results, defaults to False.
            result_formatter: Function for formatting result.
            history_enabled: This parameter is currently ignored as PEPHub does not support this.

        Returns:
            Return list of formatted string or False.
        """
        if history_enabled:
            _LOGGER.warning(
                msg="history_enabled set to true but this feature is handled by PEPHub and not Pipestat"
            )

        record_identifier = record_identifier or self.record_identifier

        result_formatter = result_formatter or self.result_formatter
        results_formatted = []

        result_identifiers = list(values.keys())

        if self.parsed_schema is not None:
            self.assert_results_defined(
                results=result_identifiers, pipeline_type=self.pipeline_type
            )

        existing = self.list_results(
            record_identifier=record_identifier,
            restrict_to=result_identifiers,
        )

        if existing:
            existing_str = ", ".join(existing)
            _LOGGER.warning(f"These results exist for '{record_identifier}': {existing_str}")
            if not force_overwrite:
                return False
            _LOGGER.info(f"Overwriting existing results: {existing_str}")

        registry = dict(
            namespace=self.pep_registry.namespace,
            name=self.pep_registry.item,
            tag=self.pep_registry.tag,
            sample_name=record_identifier,
            sample_dict=values,
        )
        # create() replaces the whole sample, so only use it for a new record;
        # update() merges, keeping results reported earlier.
        if self.check_record_exists(record_identifier):
            self.phc.sample.update(**registry)
        else:
            self.phc.sample.create(**registry, overwrite=False)

        for res_id, val in values.items():
            results_formatted.append(
                result_formatter(
                    pipeline_name=self.pipeline_name,
                    record_identifier=record_identifier,
                    res_id=res_id,
                    value=val,
                )
            )
        return results_formatted

    def set_status(
        self,
        status_identifier: str,
        record_identifier: str | None = None,
        job_id: str | None = None,
    ) -> None:
        """Set pipeline run status.

        The status identifier needs to match one of identifiers specified in
        the status schema. A basic, ready to use, status schema is shipped with
        this package.

        Args:
            status_identifier: Status to set, one of statuses defined in the status schema.
            record_identifier: Record identifier to set the pipeline status for.
            job_id: Accepted for API compatibility; not stored by this backend.
        """
        record_identifier = record_identifier or self.record_identifier
        known_status_identifiers = self.status_schema.keys()
        if status_identifier not in known_status_identifiers:
            raise UnrecognizedStatusError(
                f"'{status_identifier}' is not a defined status identifier. "
                f"These are allowed: {known_status_identifiers}"
            )
        prev_status = self.get_status(record_identifier)
        try:
            self.report(
                values={STATUS: status_identifier},
                record_identifier=record_identifier,
            )
        except Exception as e:
            _LOGGER.error(
                f"Could not insert into the status table ('{self.table_name}'). Exception: {e}"
            )
            raise
        if prev_status:
            _LOGGER.debug(f"Changed status from '{prev_status}' to '{status_identifier}'")

    def get_status(self, record_identifier: str) -> str | None:
        """Get pipeline status.

        Args:
            record_identifier: Record identifier to set the pipeline status for.

        Returns:
            Status.
        """
        try:
            result = self.select_records(
                columns=[STATUS],
                filter_conditions=[
                    {
                        "key": "record_identifier",
                        "operator": "eq",
                        "value": record_identifier,
                    }
                ],
            )
        except RecordNotFoundError:
            return None
        try:
            status = result["records"][0]["status"]
        except (IndexError, KeyError):
            status = None

        if status == "":  # PEPhub returns '' for empty cell
            status = None
        return status

    def select_records(
        self,
        columns: list[str] | None = None,
        filter_conditions: list[dict[str, Any]] | None = None,
        limit: int | None = 1000,
        cursor: int | None = None,
        bool_operator: str | None = "AND",
    ) -> dict[str, Any]:
        """Perform a `SELECT` on the table.

        Args:
            columns: Columns to include in the result.
            filter_conditions: e.g. [{"key": ["id"], "operator": "eq", "value": 1)], operator list:
                - eq for ==
                - lt for <
                - ge for >=
                - in for in_
                - like for like
            limit: Maximum number of results to retrieve per page.
            cursor: Cursor position to begin retrieving records.
            bool_operator: Perform filtering with AND or OR Logic.

        Returns:
            Records dict with structure: {
                "total_size": int,
                "page_size": int,
                "next_page_token": int,
                "records": List[Dict[{key, Any}]],
            }
        """
        if cursor:
            _LOGGER.warning("Cursor not supported for PEPHubBackend, ignoring cursor")

        def get_operator(op: Literal["eq", "lt", "ge", "gt", "in"]) -> str:
            """Get python operator for a given string.

            Args:
                op: Desired operator: "eq", "lt", "ge", "gt" or "in".

            Returns:
                Operator function.
            """
            if op == "eq":
                return "=="
            if op == "lt":
                return "<"
            if op == "ge":
                return ">="
            if op == "gt":
                return ">"
            if op == "in":
                return "in"
            raise ValueError(f"Invalid filter operator: {op}")

        project = self.phc.load_project(project_registry_path=self.pephub_path)

        if columns is not None:
            columns = copy.deepcopy(columns)
            for i in ["sample_name"]:  # PEPHub uses sample_name not record_identifier
                if i not in columns:
                    columns.insert(0, i)
            try:
                df = project.sample_table[columns].copy()
            except KeyError:
                records_dict = {
                    "total_size": 0,
                    "page_size": limit,
                    "next_page_token": 0,
                    "records": [],
                }
                return records_dict

        else:
            df = project.sample_table.copy()

        total_count = len(df)

        if filter_conditions:
            filter_expression = ""
            all_filter_expressions = []
            for filter_condition in filter_conditions:
                retrieved_operator = get_operator(filter_condition["operator"])
                if filter_condition["key"] == "record_identifier":
                    filter_condition["key"] = "sample_name"

                key = filter_condition["key"]
                value = filter_condition["value"]

                # Create query for df based on filter conditions
                if isinstance(value, list):
                    filter_expression = f"{key} {retrieved_operator} {value}"
                else:
                    filter_expression = f"{key} {retrieved_operator} '{value}'"
                all_filter_expressions.append(filter_expression)

            if len(all_filter_expressions) > 1:
                if bool_operator == "AND":
                    for filter in all_filter_expressions:
                        df = df.query(filter)
                if bool_operator == "OR":
                    filter = f"({' | '.join(str(cond) for cond in all_filter_expressions)})"
                    df = df.query(filter)

            else:
                df = df.query(filter_expression)

        df = df.rename(columns={"sample_name": "record_identifier"})

        records_list = df.to_dict("records")

        records_dict = {
            "total_size": total_count,
            "page_size": limit,
            "next_page_token": 0,
            "records": records_list,
        }

        return records_dict
