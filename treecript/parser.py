#!/usr/bin/env python
# -*- coding: utf-8 -*-

# SPDX-License-Identifier: GPL-3.0-or-later
# treecript, a process tree metrics gatherer.
# Copyright (C) 2025 Barcelona Supercomputing Center, José M. Fernández
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
# General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.

import csv
import datetime
import io
import json
import logging
import os.path
import re
import tempfile
import uuid

from typing import (
    NamedTuple,
    TYPE_CHECKING,
)

if TYPE_CHECKING:
    from typing import (
        IO,
        Optional,
        Sequence,
    )

    import pathlib

import frictionless
import pandas as pd

from .common import (
    COMMAND_JSON_FILENAME_TEMPLATE,
    COMMAND_TXT_FILENAME_TEMPLATE,
    CPU_DETAILS_FILENAME,
    DATAPACKAGE_FILENAME,
    METRICS_CSV_FILENAME_TEMPLATE,
    PARENT_SAMPLING_SESSION_FILENAME,
    PIDS_FILENAME,
    REFERENCE_PID_FILENAME,
    SAMPLING_PERIOD_FILENAME,
    SAMPLING_SESSION_FILENAME,
    STATISTICS_FILENAME,
    STATISTICS_SCHEMA,
    write_statistics_to_stream,
)

logger = logging.getLogger(__name__)

SINGLE_DOCKER_FLAGS = {
    "-d",
    "--detach",
    "--init",
    "-i",
    "--interactive",
    "--no-healthcheck",
    "--oom-kill-disable",
    "--privileged",
    "-P",
    "--publish-all",
    "-q",
    "--quiet",
    "--read-only",
    "--rm",
    "--sig-proxy",
    "-t",
    "--tty",
    "--use-api-socket",
    # A couple of common combinations
    "-ti",
    "-it",
}


def process_command(command: "Sequence[str]") -> "str":
    basename_command = os.path.basename(command[0])
    retlabel = basename_command
    if basename_command == "python":
        for i_token, token in enumerate(command[1:], 1):
            if not token.startswith("-"):
                retlabel += "\n" + os.path.basename(token)
                if retlabel == "cwltool":
                    retlabel += " " + command[i_token + 1]
                break
    elif basename_command == "java":
        for token in command[1:]:
            if not token.startswith("-"):
                retlabel += "\n" + os.path.basename(token)
                break
    elif basename_command == "docker":
        is_docker_run = False
        prev_flag = False
        for token in command[1:]:
            if is_docker_run:
                if token.startswith("-"):
                    prev_flag = token not in SINGLE_DOCKER_FLAGS
                elif prev_flag:
                    prev_flag = False
                else:
                    retlabel += "\n" + token
                    break
            elif token == "stats":
                retlabel = "docker stats"
                break
            elif token == "run":
                retlabel = "docker run"
                is_docker_run = True

    return retlabel


class MetricsParserException(Exception):
    pass


class MetricsParserResult(NamedTuple):
    series_dataset: "pathlib.Path"
    datapackage: "Optional[frictionless.Package]"
    reference_pid: "float"  # Should it be int?
    pids: "pd.DataFrame"
    statistics: "pd.DataFrame"
    num_cpu_cores: "int"
    sampling_period_seconds: "float"
    sampling_session_id: "str"
    parent_sampling_session_id: "Optional[str]"
    group_by_process_name: "Optional[str]"


def _generate_statistics_from_datapackage_to_stream(
    dp: "frictionless.Package", pfH: "IO[str]", sfH: "IO[str]"
) -> "None":
    """
    Derive `statistics.tsv` content from the contents of all the `metrics-{pid}-{create_time}.csv` files
    """
    # This is needed in case we had processed this in the past
    pfH.seek(0)
    dialect = csv.Sniffer().sniff(pfH.read(1024))
    pfH.seek(0)
    reader = csv.reader(pfH, dialect)
    headers = next(reader)
    header_dict = {header: i_header for i_header, header in enumerate(headers)}

    PID_col = header_dict["PID"]
    create_time_col = header_dict["create_time"]

    print(
        "\t".join(map(lambda f: f["name"], STATISTICS_SCHEMA["fields"])),
        file=sfH,
    )
    # Now, reading each metrics file
    for row in reader:
        native_id = row[PID_col]
        create_time_epoc = row[create_time_col]

        start = datetime.datetime.fromtimestamp(float(create_time_epoc)).astimezone()

        # Getting the program name
        command_json = COMMAND_JSON_FILENAME_TEMPLATE.format(
            native_id, create_time_epoc
        )
        with dp.get_resource(command_json) as cjR:
            cmdline = json.load(cjR.text_stream)
            assert isinstance(cmdline, list) and len(cmdline) > 0

        name: "str" = cmdline[0]

        # Getting the other values
        csv_filename = METRICS_CSV_FILENAME_TEMPLATE.format(native_id, create_time_epoc)

        with dp.get_resource(csv_filename) as cfR:
            cfR.text_stream.seek(0)
            metrics_reader = csv.reader(cfR.text_stream, delimiter=",")
            metrics_headers = next(metrics_reader)
            metric_dict = {
                metrics_header: i_metrics_header
                for i_metrics_header, metrics_header in enumerate(metrics_headers)
            }

            time_col = metric_dict["Time"]
            rchar_col = metric_dict["read_chars"]
            wchar_col = metric_dict["write_chars"]
            syscr_col = metric_dict["read_count"]
            syscw_col = metric_dict["write_count"]
            read_bytes_col = metric_dict["read_bytes"]
            write_bytes_col = metric_dict["write_bytes"]

            rss_col = metric_dict["Res"]
            vmem_col = metric_dict["Virt"]
            perc_cpu_col = metric_dict["CPU"]
            perc_mem_col = metric_dict["Memory"]

            # Initial values
            complete_str = None
            # We are assuming the last value is the valid one
            # so numbers are not being parsed and compared for
            # these fields
            rchar_str = "0"
            wchar_str = "0"
            syscr_str = "0"
            syscw_str = "0"
            read_bytes_str = "0"
            write_bytes_str = "0"

            # These values must be compared
            num_samples = 0
            peak_rss = 0
            peak_vmem = 0
            sum_rss = 0
            sum_vmem = 0
            sum_perc_cpu = 0.0
            sum_perc_mem = 0.0

            for sample in metrics_reader:
                num_samples += 1
                complete_str = sample[time_col]

                rchar_str = sample[rchar_col]
                wchar_str = sample[wchar_col]
                syscr_str = sample[syscr_col]
                syscw_str = sample[syscw_col]
                read_bytes_str = sample[read_bytes_col]
                write_bytes_str = sample[write_bytes_col]

                rss = int(sample[rss_col])
                vmem = int(sample[vmem_col])
                sum_rss += rss
                if rss > peak_rss:
                    peak_rss = rss
                sum_vmem += vmem
                if vmem > peak_vmem:
                    peak_vmem = vmem

                sum_perc_cpu += float(sample[perc_cpu_col])
                sum_perc_mem += float(sample[perc_mem_col])

        if complete_str is not None:
            try:
                complete = datetime.datetime.fromisoformat(complete_str).astimezone()
            except ValueError:
                # Pre-process complete_str for the case of python<3.11
                # where it was expecting timezone with colon separator
                complete_str_alt = re.sub(
                    r"([+-])([0-9][0-9])([0-9][0-9])$", r"\1\2:\3", complete_str
                )
                complete = datetime.datetime.fromisoformat(
                    complete_str_alt
                ).astimezone()
        else:
            complete = start

        duration = complete - start

        if num_samples > 0:
            mean_rss = sum_rss / num_samples
            mean_vmem = sum_vmem / num_samples
            mean_perc_cpu = sum_perc_cpu / num_samples
            mean_perc_mem = sum_perc_mem / num_samples
        else:
            mean_rss = 0.0
            mean_vmem = 0.0
            mean_perc_cpu = 0.0
            mean_perc_mem = 0.0

        # Write the values
        print(
            "\t".join(
                (
                    native_id,
                    name,
                    start.isoformat(),
                    complete.isoformat(),
                    str(duration.total_seconds()),
                    str(mean_perc_cpu),
                    str(mean_perc_mem),
                    str(mean_rss),
                    str(mean_vmem),
                    str(peak_rss),
                    str(peak_vmem),
                    rchar_str,
                    wchar_str,
                    syscr_str,
                    syscw_str,
                    read_bytes_str,
                    write_bytes_str,
                )
            ),
            file=sfH,
        )


def write_statistics_from_datapackage(
    dp: "frictionless.Package", destfile: "pathlib.Path"
) -> "None":
    """
    Derive `statistics.tsv` stream from the contents of all the `metrics-{pid}-{create_time}.csv` files
    """

    with (
        dp.get_resource(PIDS_FILENAME) as resource,
        destfile.open(mode="w+", encoding="utf-8") as sfH,
    ):
        _generate_statistics_from_datapackage_to_stream(dp, resource.text_stream, sfH)


def generate_statistics_from_datapackage(dp: "frictionless.Package") -> "pd.DataFrame":
    """
    Derive `statistics.tsv` stream from the contents of all the `metrics-{pid}-{create_time}.csv` files
    """

    with (
        dp.get_resource(PIDS_FILENAME) as resource,
        tempfile.NamedTemporaryFile(mode="w+", encoding="utf-8") as sfH,
    ):
        _generate_statistics_from_datapackage_to_stream(dp, resource.text_stream, sfH)
        sfH.seek(0)
        sfH.flush()
        return pd.read_table(
            sfH.name,
            na_values=["-"],
            sep="\t",
            header=0,
            dtype={
                "native_id": "Int32",
                "peak_rss": "Int64",
                "peak_vmem": "Int64",
                "rchar": "Int64",
                "wchar": "Int64",
                "syscr": "Int64",
                "syscw": "Int64",
                "read_bytes": "Int64",
                "write_bytes": "Int64",
            },
            parse_dates=["start", "complete"],
        )


def generate_statistics(
    pids_filename: "pathlib.Path", dir_name: "Optional[pathlib.Path]" = None
) -> "pd.DataFrame":
    """
    Derive `statistics.tsv` stream from the contents of all the `metrics-{pid}-{create_time}.csv` files
    """
    if dir_name is None:
        dir_name = pids_filename.parent

    with (
        pids_filename.open(mode="r", encoding="utf-8", newline="") as pfH,
        io.StringIO() as sfH,
    ):
        write_statistics_to_stream(pfH, sfH, dir_name)
        sfH.seek(0)
        return pd.read_table(
            sfH,
            na_values=["-"],
            dtype={
                "native_id": "Int32",
                "peak_rss": "Int64",
                "peak_vmem": "Int64",
                "rchar": "Int64",
                "wchar": "Int64",
                "syscr": "Int64",
                "syscw": "Int64",
                "read_bytes": "Int64",
                "write_bytes": "Int64",
            },
            parse_dates=["start", "complete"],
        )


def metrics_parser(
    series_dataset: "pathlib.Path",
    group_by_process_name: "Optional[str]" = None,
    default_sampling_session_id: "Optional[str]" = None,
) -> "MetricsParserResult":
    # if not series_dataset.is_dir():
    #     errmsg = f"Path {series_dataset.as_posix()} is not a directory"
    #     logger.error(errmsg)
    #     raise MetricsParserException(errmsg)

    sampling_session_id: "Optional[str]" = default_sampling_session_id
    parent_sampling_session_id: "Optional[str]" = None
    dp: "Optional[frictionless.Package]" = None

    statistics: "Optional[pd.DataFrame]" = None

    # current style
    datapackage_filename = series_dataset / DATAPACKAGE_FILENAME
    if series_dataset.is_file() or datapackage_filename.is_file():
        try:
            # It is able to work both with ZIP and directories!!!!
            dp = frictionless.Package(series_dataset)  # type: ignore[misc]
        except BaseException as be:
            errmsg = f"Error while parsing the datapackage {series_dataset.as_posix()} (see stack trace)"
            logger.exception(errmsg)

            raise MetricsParserException from be

        # TODO: validate and perform actions after the validation
        # validation_report = datapackage.validate()

        if not dp.has_resource(REFERENCE_PID_FILENAME):
            errmsg = f"Resource {REFERENCE_PID_FILENAME} is not within {series_dataset.as_posix()}"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with dp.get_resource(REFERENCE_PID_FILENAME) as resource:
            reference_pid = resource.text_stream.readline()

        if not dp.has_resource(SAMPLING_PERIOD_FILENAME):
            errmsg = f"Resource {SAMPLING_PERIOD_FILENAME} is not within {series_dataset.as_posix()}"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with dp.get_resource(SAMPLING_PERIOD_FILENAME) as resource:
            sampling_period_seconds = float(resource.text_stream.readline())

        if not dp.has_resource(CPU_DETAILS_FILENAME):
            errmsg = f"Resource {CPU_DETAILS_FILENAME} is not within {series_dataset.as_posix()}"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with dp.get_resource(CPU_DETAILS_FILENAME) as resource:
            cpu_details = json.load(resource.text_stream)

        if dp.has_resource(PARENT_SAMPLING_SESSION_FILENAME):
            with dp.get_resource(PARENT_SAMPLING_SESSION_FILENAME) as resource:
                parent_sampling_session_id = resource.text_stream.readline()

        if not dp.has_resource(SAMPLING_SESSION_FILENAME):
            errmsg = f"Resource {SAMPLING_SESSION_FILENAME} is not within {series_dataset.as_posix()}"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with dp.get_resource(SAMPLING_SESSION_FILENAME) as resource:
            sampling_session_id = resource.text_stream.readline()

        if not dp.has_resource(PIDS_FILENAME):
            errmsg = (
                f"Resource {PIDS_FILENAME} is not within {series_dataset.as_posix()}"
            )
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with dp.get_resource(PIDS_FILENAME) as resource:
            # Reading all the pids
            pids = pd.read_table(
                resource.text_stream,
                na_values=["-"],
                dtype={"PID": "Int32", "PPID": "Int32"},
                parse_dates=["Time"],
            )

        if dp.has_resource(STATISTICS_FILENAME):
            try:
                with dp.get_resource(STATISTICS_FILENAME) as resource:
                    # Reading all the pids
                    statistics = pd.read_table(
                        resource.text_stream,
                        na_values=["-"],
                        dtype={
                            "native_id": "Int32",
                            "peak_rss": "Int64",
                            "peak_vmem": "Int64",
                            "rchar": "Int64",
                            "wchar": "Int64",
                            "syscr": "Int64",
                            "syscw": "Int64",
                            "read_bytes": "Int64",
                            "write_bytes": "Int64",
                        },
                        parse_dates=["start", "complete"],
                    )
            except BaseException:
                logger.warning(
                    f"Unable to read resource {STATISTICS_FILENAME}. Falling back to compute it"
                )

        # Fallback
        if statistics is None:
            statistics = generate_statistics_from_datapackage(dp)
    else:
        # old style
        reference_pid_filename = series_dataset / REFERENCE_PID_FILENAME
        if not reference_pid_filename.is_file():
            errmsg = f"Path {reference_pid_filename.as_posix()} is not a filename"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with reference_pid_filename.open(mode="r", encoding="utf-8") as rF:
            reference_pid = float(rF.readline())

        sampling_period_filename = series_dataset / SAMPLING_PERIOD_FILENAME
        if not sampling_period_filename.is_file():
            errmsg = f"Path {sampling_period_filename.as_posix()} is not a filename"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with sampling_period_filename.open(mode="r", encoding="utf-8") as sF:
            sampling_period_seconds = float(sF.readline())

        cpu_details_filename = series_dataset / CPU_DETAILS_FILENAME
        if not cpu_details_filename.is_file():
            errmsg = f"Path {cpu_details_filename.as_posix()} is not a filename"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        with cpu_details_filename.open(mode="r", encoding="utf-8") as cF:
            cpu_details = json.load(cF)

        parent_sampling_session_filename = (
            series_dataset / PARENT_SAMPLING_SESSION_FILENAME
        )
        if parent_sampling_session_filename.is_file():
            try:
                with parent_sampling_session_filename.open(
                    mode="r", encoding="utf-8"
                ) as pssF:
                    parent_sampling_session_id = pssF.readline()
            except BaseException:
                logger.warning(
                    f"File {parent_sampling_session_filename.as_posix()} could not be read"
                )

        sampling_session_filename = series_dataset / SAMPLING_SESSION_FILENAME
        if sampling_session_filename.is_file():
            try:
                with sampling_session_filename.open(mode="r", encoding="utf-8") as ssF:
                    sampling_session_id = ssF.readline()
            except BaseException:
                logger.warning(
                    f"File {sampling_session_filename.as_posix()} could not be read"
                )
        else:
            logger.warning(
                f"Path {sampling_session_filename.as_posix()} is not a filename"
            )

        pids_filename = series_dataset / PIDS_FILENAME
        if not pids_filename.is_file():
            errmsg = f"Path {pids_filename.as_posix()} is not a filename"
            logger.error(errmsg)
            raise MetricsParserException(errmsg)

        # Reading all the pids
        pids = pd.read_table(
            pids_filename,
            na_values=["-"],
            dtype={"PID": "Int32", "PPID": "Int32"},
            parse_dates=["Time"],
        )

        statistics_filename = series_dataset / STATISTICS_FILENAME
        if statistics_filename.is_file():
            # Reading all the pids
            statistics = pd.read_table(
                statistics_filename,
                na_values=["-"],
                dtype={
                    "native_id": "Int32",
                    "peak_rss": "Int32",
                    "peak_vmem": "Int32",
                    "rchar": "Int32",
                    "wchar": "Int32",
                    "syscr": "Int32",
                    "syscw": "Int32",
                    "read_bytes": "Int32",
                    "write_bytes": "Int32",
                },
                parse_dates=["start", "complete"],
            )
        else:
            statistics = generate_statistics(pids_filename, series_dataset)

    # Default, generating a random id
    if sampling_session_id is None:
        sampling_session_id = str(uuid.uuid4())

    # TODO, compute this per CPU
    num_cpu_cores = int(cpu_details[0]["cpu cores"])
    num_cpu_processors = len(cpu_details[0]["processors"])
    factor_cores_processors = float(num_cpu_cores) / float(num_cpu_processors)  # noqa: F841

    logger.info(
        f"Processing dataset {series_dataset.as_posix()} about pid {reference_pid}"
    )

    # Generating the needed columns to generate a tree structure
    pids["node"] = pids.apply(
        lambda row: str(row.create_time) + "_" + str(row.PID), axis=1
    )
    pids["parent"] = pids.apply(
        lambda row: (
            str(row.ppid_create_time) + "_" + str(row.PPID)
            if not pd.isna(row.PPID)
            else pd.NA
        ),
        axis=1,
    )

    # Now, let's read the command lines
    main_commands = []
    command_labels = []
    full_command = []
    full_stats = []
    subtree_root = []
    metrics_csv_filenames = []
    command_json_filenames = []
    command_txt_filenames = []
    for index, row in pids.iterrows():
        rel_command_txt = COMMAND_TXT_FILENAME_TEMPLATE.format(row.PID, row.create_time)
        command_txt_filenames.append(rel_command_txt)

        rel_command_json = COMMAND_JSON_FILENAME_TEMPLATE.format(
            row.PID, row.create_time
        )
        command_json_filenames.append(rel_command_json)

        if dp is not None:
            with dp.get_resource(rel_command_json) as res:
                command_json = json.load(res.text_stream)
        else:
            command_json_filename = series_dataset / rel_command_json
            with command_json_filename.open(mode="r", encoding="utf-8") as cH:
                command_json = json.load(cH)

        assert isinstance(command_json, list)
        full_command.append(command_json)
        command = process_command(command_json)
        main_commands.append(command)
        command_labels.append(command + "\n" + str(index))
        subtree_root.append(
            command.startswith(group_by_process_name)
            if group_by_process_name is not None
            else row.PID == reference_pid
        )

        rel_metrics_csv = METRICS_CSV_FILENAME_TEMPLATE.format(row.PID, row.create_time)
        if dp is not None:
            with dp.get_resource(rel_metrics_csv) as res:
                # Assure it is at the beginning
                res.text_stream.seek(0)
                metrics = pd.read_csv(res.text_stream, parse_dates=["Time"])
        else:
            metrics_csv_filename = series_dataset / rel_metrics_csv
            metrics = pd.read_csv(metrics_csv_filename, parse_dates=["Time"])

        # Focus on groups based on the core where it was working
        # grouped = metrics.groupby(["core_num"])
        # print(metrics.head())
        full_stats.append(metrics)
        metrics_csv_filenames.append(rel_metrics_csv)

    pids["command"] = main_commands
    pids["command_label"] = command_labels
    pids["full_command"] = full_command
    pids["full_stats"] = pd.array(full_stats, dtype="object", copy=False)
    pids["subtree_root"] = subtree_root
    pids["metrics_csv_filename"] = metrics_csv_filenames
    pids["command_json_filename"] = command_json_filenames
    pids["command_txt_filename"] = command_txt_filenames

    return MetricsParserResult(
        series_dataset=series_dataset,
        datapackage=dp,
        reference_pid=reference_pid,
        pids=pids,
        statistics=statistics,
        num_cpu_cores=num_cpu_cores,
        sampling_period_seconds=sampling_period_seconds,
        sampling_session_id=sampling_session_id,
        parent_sampling_session_id=parent_sampling_session_id,
        group_by_process_name=group_by_process_name,
    )


def timedelta_full_formatter(td: "pd.Timedelta") -> "str":
    return str(td)


def timedelta_noday_formatter(td: "pd.Timedelta") -> "str":
    if td.components.days > 0:
        return timedelta_full_formatter(td)

    if td.components.milliseconds > 0:
        return "{0:02d}:{1:02d}:{2:02d}.{3:03d}".format(
            td.components.hours,
            td.components.minutes,
            td.components.seconds,
            td.components.milliseconds,
        )
    else:
        return "{0:02d}:{1:02d}:{2:02d}".format(
            td.components.hours, td.components.minutes, td.components.seconds
        )
