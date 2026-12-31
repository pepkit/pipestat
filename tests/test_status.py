"""Tests for pipestat's status checking/management functionality"""

import os
from tempfile import NamedTemporaryFile

import pytest

from pipestat import SamplePipestatManager
from pipestat.const import FILE_KEY, STATUS_FILE_DIR
from pipestat.exceptions import UnrecognizedStatusError

from .conftest import (
    BACKEND_KEY_FILE,
    db_context,
)


class TestStatus:
    def test_status_ignores_record_sharing_name_prefix(self, schema_file_path, tmp_path):
        """A flag for 's1_extra' is not read as the status of 's1'."""
        psm = SamplePipestatManager(
            results_file_path=str(tmp_path / "results.yaml"),
            schema_path=schema_file_path,
        )
        psm.set_status(record_identifier="s1_extra", status_identifier="failed")
        assert psm.get_status(record_identifier="s1") is None
        psm.set_status(record_identifier="s1", status_identifier="running")
        assert psm.get_status(record_identifier="s1") == "running"
        assert psm.get_status(record_identifier="s1_extra") == "failed"

    def test_status_file_default_location(self, schema_file_path, results_file_path):
        """status file location is set to the results file dir
        if not specified"""
        psm = SamplePipestatManager(
            results_file_path=results_file_path,
            schema_path=schema_file_path,
        )
        assert psm.cfg[STATUS_FILE_DIR] == os.path.dirname(psm.cfg[FILE_KEY])

    @pytest.mark.backends("file", "db")
    @pytest.mark.parametrize("status_id", ["running", "failed", "completed"])
    def test_status_not_configured(
        self, schema_file_path, config_file_path, backend, backend_data, status_id
    ):
        """Status management works even in case it has not been configured."""
        with db_context(backend):
            args = dict(
                schema_path=schema_file_path,
            )
            args.update(backend_data)
            psm = SamplePipestatManager(**args)
            psm.set_status(record_identifier="sample1", status_identifier=status_id)
            assert psm.get_status(record_identifier="sample1") == status_id

    @pytest.mark.backends("file", "db")
    @pytest.mark.parametrize("status_id", ["running_custom", "failed_custom", "completed_custom"])
    def test_custom_status_schema(
        self,
        backend,
        backend_data,
        status_id,
        custom_status_schema2,
    ):
        """Status management works even in case it has not been configured."""
        with db_context(backend) as _connection:
            args = dict(
                schema_path=custom_status_schema2,
            )
            args.update(backend_data)
            psm = SamplePipestatManager(**args)

            psm.set_status(record_identifier="sample1", status_identifier=status_id)
            assert psm.get_status(record_identifier="sample1") == status_id

    @pytest.mark.backends("file", "db")
    @pytest.mark.parametrize("status_id", ["NOTINSCHEMA"])
    def test_status_not_in_schema__raises_expected_error(
        self, schema_file_path, config_file_path, backend, backend_data, status_id
    ):
        """A status to set must be a value declared in the active schema, whether default or custom."""
        with db_context(backend) as _connection:
            args = dict(
                schema_path=schema_file_path,
            )
            args.update(backend_data)
            psm = SamplePipestatManager(**args)
            with pytest.raises(UnrecognizedStatusError):
                psm.set_status(record_identifier="sample1", status_identifier=status_id)

    @pytest.mark.parametrize(
        ["rec_id", "val"],
        [
            ("sample1", {"name_of_something": "test_name"}),
        ],
    )
    @pytest.mark.parametrize("backend", [BACKEND_KEY_FILE])
    def test_clear_status_for_filebackend(
        self,
        rec_id,
        val,
        config_file_path,
        schema_file_path,
        results_file_path,
        backend,
    ):
        """Test clearing flag files"""
        with NamedTemporaryFile() as f:
            results_file_path = f.name
            args = dict(schema_path=schema_file_path)
            backend_data = (
                {"config_file": config_file_path}
                if backend == "db"
                else {"results_file_path": results_file_path}
            )
            args.update(backend_data)
            psm = SamplePipestatManager(**args)
            psm.report(record_identifier=rec_id, values=val)
            psm.set_status(status_identifier="running", record_identifier=rec_id)
            status = psm.get_status(record_identifier=rec_id)
            assert status == "running"
            psm.clear_status(record_identifier=rec_id)
            status = psm.get_status(record_identifier=rec_id)
            assert status is None
