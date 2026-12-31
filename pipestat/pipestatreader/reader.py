import logging
import os
from typing import Any

import fastapi
import uvicorn
from pydantic import BaseModel

from pipestat import SamplePipestatManager
from pipestat.exceptions import RecordNotFoundError
from pipestat.reports import fetch_pipeline_results

_LOGGER = logging.getLogger(__name__)

app = fastapi.FastAPI(
    title="Pipestat Reader",
    description="Allows reading pipestat files from a PostgreSQL Database",
    version="0.01",
)


class FilterQuery(BaseModel):
    column_names: list[str] | None = None
    filter_conditions: list[tuple[str, str, str]] | None = None


@app.get("/", response_model=None)
async def home() -> dict[str, Any]:
    """Display the home page.

    Returns:
        Home page message.
    """
    return {"Home": "Welcome"}


@app.get("/data/{record_identifier}", response_model=None)
async def retrieve_results_one_record(record_identifier: str) -> dict[str, Any]:
    """Get all the results for one record.

    Args:
        record_identifier: Record identifier.

    Returns:
        Result data for the record.
    """
    try:
        result = psm.retrieve_one(record_identifier=record_identifier)
    except RecordNotFoundError:
        return {"result": "Record not found"}
    return {"result": result}


@app.get("/data/", response_model=None)
async def retrieve_all_records() -> dict[str, Any]:
    """Get all reported records.

    Returns:
        All reported records.
    """
    try:
        result = psm.select_records()
    except RecordNotFoundError:
        return {"result": "Record not found"}
    return {"result": result}


@app.get("/data/{record_identifier}/{result_identifier}", response_model=None)
async def retrieve_results(record_identifier: str, result_identifier: str) -> dict[str, Any]:
    """Get specific result given a record identifier and a result identifier.

    Args:
        record_identifier: Record identifier.
        result_identifier: Result identifier.

    Returns:
        Specific result data.
    """
    try:
        result = psm.retrieve_one(
            record_identifier=record_identifier, result_identifier=result_identifier
        )
    except RecordNotFoundError:
        # TODO this should be more specific than record not found because maybe it's just the result that does not exist
        return {"result": "Record not found"}
    return {"result": result}


@app.get("/output_schema/", response_model=None)
async def retrieve_output_schema(pipeline_type: str | None = None) -> dict[str, Any]:
    """Get the output_schema used by the PipestatManager.

    Args:
        pipeline_type: Pipeline type ('sample' or 'project').

    Returns:
        Output schema.
    """
    if pipeline_type == "sample":
        return {"output schema": psm.schema._sample_level_data}
    if pipeline_type == "project":
        return {"output schema": psm.schema._project_level_data}
    if pipeline_type is None:
        return {"output schema": psm.schema}
    else:
        return {"output schema": "output schema not found"}


@app.get("/all_table_contents/", response_model=None)
async def retrieve_table_contents() -> dict[str, Any]:
    """Get all table contents.

    Returns:
        All table contents.
    """
    # Add skip and limit here as well.
    results = psm.select_records()
    return {"table_contents": results}


@app.get("/{file_type}/", response_model=None)
async def retrieve_filetype(file_type: str) -> dict[str, Any]:
    """Get all records by filetype.

    Args:
        file_type: File type to filter by.

    Returns:
        Records filtered by file type.
    """
    records_by_filetype = []
    all_records = psm.select_records()["records"]
    for sample in all_records:
        file_result = fetch_pipeline_results(
            project=psm,
            sample_name=sample["record_identifier"],
            inclusion_fun=lambda x: x == file_type,
        )
        records_by_filetype.append(file_result)
    return {"records_by_filetype": records_by_filetype}


@app.post("/filtered_table_contents/", response_model=None)
async def retrieve_filtered_table_contents(
    query_filter: FilterQuery | None = None,
) -> dict[str, Any]:
    """Get column contents for specific column names and/or filter conditions.

    Example query:
    {
      "column_names": [
        "md5sum", "status"
      ],
      "filter_conditions": [["record_identifier", "eq", "random_sample_id2"]]
    }

    Args:
        query_filter: Optional filter query with column names and filter conditions.

    Returns:
        Filtered table contents.
    """
    query_filter = query_filter or FilterQuery()
    results = psm.select_records(
        columns=query_filter.column_names,
        filter_conditions=[
            {"key": key, "operator": operator, "value": value}
            for key, operator, value in query_filter.filter_conditions or []
        ],
    )
    return {"response": results}


def create_global_pipestatmanager(pipestatcfg: str) -> None:
    """Build a global pipestatmanager to be used by the endpoints.

    Args:
        pipestatcfg: Path to pipestat config file.
    """
    global psm
    psm = SamplePipestatManager(config_file=pipestatcfg)


if __name__ != "__main__":
    if os.environ.get("PIPESTAT_CONFIG") is not None:
        pipestatcfg = os.environ.get("PIPESTAT_CONFIG")
        create_global_pipestatmanager(pipestatcfg)
    else:
        _LOGGER.error("Configure by setting PIPESTAT_CONFIG env var")


def main(
    configfile: str | None = None,
    host: str | None = None,
    port: int | None = None,
) -> None:
    """Passes relevant info to create a global pipestat manager and then utilizes uvicorn to run at the host address and port.

    These parameters are passed during `pipestat serve` cli usage.

    Args:
        configfile: A path to a pipestat configfile.
        host: Host address for uvicorn server.
        port: Port number for uvicorn server.
    """
    pipestatcfg = configfile or os.environ.get("PIPESTAT_CONFIG")
    if pipestatcfg is None:
        _LOGGER.error(
            "A pipestat configuration file must be supplied."
            "Configure by setting PIPESTAT_CONFIG env var or pass as input argument using --config"
        )
    create_global_pipestatmanager(pipestatcfg)
    # Note input argument app vs "reader:app" causes different behavior when using uvicorn.run
    uvicorn.run(
        app,
        host=host or "0.0.0.0",
        port=port or 8001,
    )


if __name__ == "__main__":
    main()
