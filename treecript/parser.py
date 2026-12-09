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

import json
import logging
import os.path
import uuid

from typing import (
    NamedTuple,
    TYPE_CHECKING,
)

if TYPE_CHECKING:
    from typing import (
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
    num_cpu_cores: "int"
    sampling_period_seconds: "float"
    sampling_session_id: "str"
    parent_sampling_session_id: "Optional[str]"
    group_by_process_name: "Optional[str]"


def metrics_parser(
    series_dataset: "pathlib.Path",
    group_by_process_name: "Optional[str]" = None,
    default_sampling_session_id: "Optional[str]" = None,
) -> "MetricsParserResult":
    if not series_dataset.is_dir():
        errmsg = f"Path {series_dataset.as_posix()} is not a directory"
        logger.error(errmsg)
        raise MetricsParserException(errmsg)

    sampling_session_id: "Optional[str]" = default_sampling_session_id
    parent_sampling_session_id: "Optional[str]" = None
    dp: "Optional[frictionless.Package]" = None

    # current style
    datapackage_filename = series_dataset / DATAPACKAGE_FILENAME
    if series_dataset.is_file() or datapackage_filename.is_file():
        try:
            # It is able to work both with ZIP and directories!!!!
            dp = frictionless.Package(series_dataset)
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
