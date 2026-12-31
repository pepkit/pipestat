import argparse
import json
import os
import sys
from dataclasses import asdict
from logging import getLogger

import logmuse
from ubiquerg import expandpath

from .argparser import (
    HISTORY_CMD,
    INFER_SCHEMA_CMD,
    INIT_CMD,
    INSPECT_CMD,
    LINK_CMD,
    REMOVE_CMD,
    REPORT_CMD,
    RETRIEVE_CMD,
    SERVE_CMD,
    STATUS_CMD,
    STATUS_GET_CMD,
    STATUS_SET_CMD,
    SUMMARIZE_CMD,
    build_argparser,
)
from .const import CANONICAL_TYPES, PKG_NAME, SCHEMA_KEY, SCHEMA_TYPE_KEY
from .exceptions import PipestatDependencyError, PipestatStartupError, SchemaNotFoundError
from .helpers import init_generic_config
from .job_state import slurm_job_state
from .pipestat import PipestatManager

_LOGGER = getLogger(PKG_NAME)


def main(test_args: list[str] | None = None) -> None:
    """Primary workflow."""
    from inspect import getdoc

    parser = logmuse.add_logging_options(build_argparser(getdoc(PipestatManager)))
    if test_args:
        args = parser.parse_args(test_args)
    else:
        args = parser.parse_args()
    if args.command is None:
        parser.print_help(sys.stderr)
        sys.exit(1)
    global _LOGGER
    _LOGGER = logmuse.logger_via_cli(args, make_root=True)
    _LOGGER.debug("Args namespace:\n{}".format(args))
    if args.command == INIT_CMD:
        sys.exit(int(not init_generic_config()))

    if args.command == INFER_SCHEMA_CMD:
        from .infer import infer_schema

        infer_schema(
            results_file=args.results_file,
            output_file=args.output,
            level=args.level,
            strict=args.strict,
            pipeline_name=getattr(args, "pipeline_name", None),
        )
        sys.exit(0)

    # if args.config and not args.schema and args.command != STATUS_CMD:
    #     parser.error("the following arguments are required: -s/--schema")
    if not args.config and not args.results_file:
        # Try to get either the config or the results file from env variables:
        args.config = os.getenv("PIPESTAT_CONFIG")
        args.results_file = os.getenv("PIPESTAT_RESULTS_FILE")
        if not args.config and not args.results_file:
            msg = (
                "Either a config file or a results file must be provided. Either must be supplied to the object "
                "constructor or via environment variable. \nPlease see: http://pipestat.databio.org/en/dev/cli/"
            )
            raise PipestatStartupError(msg)
        else:
            # at least config or results_file was found, so simply pass
            pass

    def _create_psm_from_args(args: argparse.Namespace) -> PipestatManager:
        """Create PipestatManager from CLI args using the appropriate classmethod."""
        if args.config:
            return PipestatManager.from_config(
                config=args.config,
                pipeline_type=getattr(args, "pipeline_type", None),
            )
        else:
            return PipestatManager.from_file_backend(
                results_file_path=args.results_file,
                schema_path=getattr(args, "schema", None),
                pipeline_type=getattr(args, "pipeline_type", None),
                flag_file_dir=getattr(args, "flag_dir", None),
            )

    if args.command == SUMMARIZE_CMD:
        psm = _create_psm_from_args(args)
        results_path = args.config or args.results_file
        portable = args.portable or False
        mode = getattr(args, "mode", "table") or "table"
        html_report_path = psm.summarize(portable=portable, mode=mode)
        _LOGGER.info(f"\nGenerating HTML Report from {results_path} at: {html_report_path}\n")

        sys.exit(0)

    if args.command == LINK_CMD:
        psm = _create_psm_from_args(args)
        linkdir = psm.link(link_dir=args.link_dir)
        _LOGGER.info(f"\nGenerating symlink directory at: {linkdir}\n")
        sys.exit(0)

    if args.command == SERVE_CMD:
        # Imported here because loading the reader connects to the configured backend
        try:
            from .pipestatreader.reader import main as readermain
        except ImportError as e:
            raise PipestatDependencyError(
                "Missing required dependencies for this usage, e.g. try pip install pipestat['pipestatreader']"
            ) from e
        readermain(configfile=args.config, host=args.host, port=args.port)
        sys.exit(0)

    psm = _create_psm_from_args(args)
    types_to_read_from_json = ["object"] + list(CANONICAL_TYPES.keys())

    # The next few commands require a record_identifier. Need to also check ENV variables for its existence.
    if not hasattr(args, "record_identifier") or getattr(args, "record_identifier", None) is None:
        args.record_identifier = os.getenv("PIPESTAT_RECORD_IDENTIFIER")

    if args.command == REPORT_CMD:
        value = args.value
        if psm.cfg[SCHEMA_KEY] is None:
            raise SchemaNotFoundError(msg="The schema is required to report results", cli=True)
        result_metadata = psm.result_schemas[args.result_identifier]
        if result_metadata[SCHEMA_TYPE_KEY] in types_to_read_from_json:
            path_to_read = expandpath(value)
            if os.path.exists(path_to_read):
                from json import load

                _LOGGER.info(f"Reading JSON file: {path_to_read}")
                with open(path_to_read, "r") as json_file:
                    value = load(json_file)
            else:
                _LOGGER.info(f"Path to read for {value} doesn't exist: {path_to_read}")

        reported_results = psm.report(
            record_identifier=args.record_identifier,
            values={args.result_identifier: value},
            force_overwrite=args.overwrite,
            strict_type=args.skip_convert,
        )
        if reported_results is not False:
            for r in reported_results:
                print(r)
    if args.command == INSPECT_CMD:
        print("\n")
        print(psm)
        if args.data and psm.file:
            print("\nData:")
            print(psm.backend._data)
    if args.command == REMOVE_CMD:
        psm.remove(
            result_identifier=args.result_identifier,
            record_identifier=args.record_identifier,
        )
    if args.command == RETRIEVE_CMD:
        print(
            psm.retrieve_one(
                record_identifier=args.record_identifier,
            )
        )
    if args.command == STATUS_CMD:
        if args.subcommand == STATUS_GET_CMD:
            if args.check_job:
                res = psm.resolve_status(args.record_identifier, job_state_fn=slurm_job_state)
                print(json.dumps(asdict(res)))
            else:
                print(psm.get_status(record_identifier=args.record_identifier))
        if args.subcommand == STATUS_SET_CMD:
            psm.set_status(
                status_identifier=args.status_identifier,
                record_identifier=args.record_identifier,
                job_id=args.job_id,
            )
    if args.command == HISTORY_CMD:
        print(f"\nHistory for Record: {args.record_identifier}")
        print(
            psm.retrieve_history(
                record_identifier=args.record_identifier, result_identifier=args.result_identifier
            )
        )

    sys.exit(0)
