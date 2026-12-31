import glob
import os
from tempfile import NamedTemporaryFile, TemporaryDirectory

import pytest
from yacman import YAMLConfigManager

from pipestat import SamplePipestatManager


class TestMultiResultFiles:
    @pytest.mark.parametrize("backend", ["file"])
    def test_multi_results_not_implemented(
        self,
        config_file_path,
        results_file_path,
        recursive_schema_file_path,
        backend,
        range_values,
    ):
        with NamedTemporaryFile() as f, TemporaryDirectory() as temp_dir:
            results_file_path = f.name
            single_results_file_path = "{record_identifier}_results.yaml"
            results_file_path = os.path.join(temp_dir, single_results_file_path)
            args = dict(schema_path=recursive_schema_file_path)
            backend_data = {"results_file_path": results_file_path}
            args.update(backend_data)

            # with pytest.raises(NotImplementedError):
            SamplePipestatManager(**args)

    @pytest.mark.parametrize("backend", ["file"])
    def test_multi_results_basic(
        self,
        config_file_path,
        results_file_path,
        recursive_schema_file_path,
        backend,
        range_values,
    ):
        with TemporaryDirectory() as temp_dir:
            single_results_file_path = "{record_identifier}_results.yaml"
            results_file_path = os.path.join(temp_dir, single_results_file_path)
            args = dict(schema_path=recursive_schema_file_path)
            n = 3

            for i in range_values[:n]:
                r_id = i[0]
                val = i[1]
                backend_data = {"record_identifier": r_id, "results_file_path": results_file_path}
                args.update(backend_data)
                psm = SamplePipestatManager(**args)
                psm.report(record_identifier=r_id, values=val)

            files = glob.glob(os.path.dirname(psm.file) + "**/*.yaml")
            assert len(files) == n

    @pytest.mark.parametrize("backend", ["file"])
    def test_multi_results_summarize(
        self,
        config_file_path,
        results_file_path,
        recursive_schema_file_path,
        backend,
        range_values,
    ):
        with TemporaryDirectory() as temp_dir:
            single_results_file_path = "{record_identifier}/results.yaml"
            results_file_path = os.path.join(temp_dir, single_results_file_path)
            args = dict(schema_path=recursive_schema_file_path)
            n = 3

            for i in range_values[:n]:
                r_id = i[0]
                val = i[1]
                backend_data = {"record_identifier": r_id, "results_file_path": results_file_path}
                args.update(backend_data)
                psm = SamplePipestatManager(**args)
                psm.report(record_identifier=r_id, values=val)

            psm.summarize()
            data = YAMLConfigManager.from_yaml_file(
                os.path.join(temp_dir, "aggregate_results.yaml")
            )
            assert r_id in data[psm.pipeline_name][psm.pipeline_type].keys()

    @pytest.mark.parametrize("backend", ["file"])
    def test_template_path_without_record_identifier(
        self,
        config_file_path,
        results_file_path,
        recursive_schema_file_path,
        backend,
        range_values,
    ):
        """PSM created with template path and no record_identifier can check status and list results."""
        with TemporaryDirectory() as temp_dir:
            results_file_path = os.path.join(temp_dir, "{record_identifier}/results.yaml")
            psm = SamplePipestatManager(
                results_file_path=results_file_path,
                schema_path=recursive_schema_file_path,
            )
            # These are what looper calls on a PSM without record_identifier
            assert psm.count_records() == 0
            r_id = range_values[0][0]
            assert psm.backend.check_record_exists(record_identifier=r_id) is False
            assert psm.backend.list_results(record_identifier=r_id) == []

    @pytest.mark.parametrize("backend", ["file"])
    def test_status_readable_from_manager_without_record_identifier(
        self,
        config_file_path,
        results_file_path,
        recursive_schema_file_path,
        backend,
        range_values,
    ):
        """Status set per record is visible to a manager built without a record_identifier.

        This is looper's flow: the pipeline writes its own status under
        '<results_dir>/<record>/', while looper builds one manager per pipeline
        interface with no record_identifier and asks it about each record in
        turn. If the '{record_identifier}' placeholder is not substituted when
        the flag is looked up, every status reads back as None, so `looper
        check` shows nothing and `looper rerun` skips even failed records.
        """
        with TemporaryDirectory() as temp_dir:
            results_file_path = os.path.join(temp_dir, "{record_identifier}/results.yaml")
            args = dict(schema_path=recursive_schema_file_path)
            statuses = {}

            for r_id, val in range_values[:3]:
                writer = SamplePipestatManager(
                    record_identifier=r_id, results_file_path=results_file_path, **args
                )
                writer.report(record_identifier=r_id, values=val)
                writer.set_status(record_identifier=r_id, status_identifier="completed")
                statuses[r_id] = "completed"
                # The flag belongs beside that record's own results file.
                assert os.path.exists(
                    os.path.join(temp_dir, r_id, f"{writer.pipeline_name}_{r_id}_completed.flag")
                )

            reader = SamplePipestatManager(results_file_path=results_file_path, **args)
            assert reader.record_identifier is None
            for r_id, expected in statuses.items():
                assert reader.get_status(record_identifier=r_id) == expected

            # A record that never ran still has no status.
            assert reader.get_status(record_identifier="never_ran") is None

            # And the reader can move a record on, writing into the same place.
            moved = next(iter(statuses))
            reader.set_status(record_identifier=moved, status_identifier="waiting")
            assert reader.get_status(record_identifier=moved) == "waiting"
            assert os.path.exists(
                os.path.join(temp_dir, moved, f"{reader.pipeline_name}_{moved}_waiting.flag")
            )
