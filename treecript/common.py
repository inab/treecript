#!/usr/bin/env python
# -*- coding: utf-8 -*-

# SPDX-License-Identifier: GPL-3.0-or-later
# treecript, a process tree metrics gatherer.
# Copyright (C) 2026 Barcelona Supercomputing Center, José M. Fernández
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

import copy
import csv
import datetime
import json
import logging
import pathlib
import re
from typing import (
    NamedTuple,
    TYPE_CHECKING,
)

if TYPE_CHECKING:
    from typing import (
        Any,
        Final,
        IO,
        Mapping,
        MutableMapping,
        Optional,
        Sequence,
        Tuple,
        TypedDict,
        Union,
    )

    from typing_extensions import (
        Required,
        TypeAlias,
    )

    class FrictionlessConstraints(TypedDict, total=False):
        required: bool
        unique: bool
        minimum: float
        minLength: int

    class FrictionlessDialect(TypedDict, total=False):
        delimiter: str
        lineTerminator: str

    class FrictionlessResource(TypedDict, total=False):
        name: Required[str]
        path: Required[str]
        description: str
        mediatype: str
        bytes: int
        format: str
        schema: str
        hash: str
        dialect: FrictionlessDialect

    class FrictionlessField(TypedDict, total=False):
        name: Required[str]
        type: Required[str]
        description: str
        title: str
        constraints: FrictionlessConstraints
        itemType: str
        delimiter: str
        missingValues: Sequence[str]

    class FrictionlessForeignKeyReference(TypedDict, total=False):
        fields: Required[Sequence[str]]
        resource: str

    class FrictionlessForeignKey(TypedDict, total=False):
        fields: Required[Sequence[str]]
        reference: FrictionlessForeignKeyReference

    FrictionlessDataPackage = TypedDict(
        "FrictionlessDataPackage",
        {
            "$schema": str,
            "version": str,
            "created": str,
            "lastModified": str,
            "fields": Required[Sequence[FrictionlessField]],
            "uniqueKeys": Sequence[Sequence[str]],
            "fieldsMatch": str,
            "foreignKeys": Sequence[FrictionlessForeignKey],
            "primaryKey": Sequence[str],
        },
        total=False,
    )

    CPUInfo: TypeAlias = MutableMapping[str, Any]

CPU_DETAILS_FILENAME: "Final[str]" = "cpu_details.json"
CORE_AFFINITY_FILENAME: "Final[str]" = "core_affinity.json"
REFERENCE_PID_FILENAME: "Final[str]" = "reference_pid.txt"
SAMPLING_PERIOD_FILENAME: "Final[str]" = "sampling-period-seconds.txt"
SAMPLING_SESSION_FILENAME: "Final[str]" = "sampling_session.txt"
PARENT_SAMPLING_SESSION_FILENAME: "Final[str]" = "parent_sampling_session.txt"
PIDS_FILENAME: "Final[str]" = "pids.txt"
AGGREGATION_METRICS_FILENAME: "Final[str]" = "agg_metrics.tsv"
STATISTICS_FILENAME: "Final[str]" = "statistics.tsv"

METRICS_CSV_FILENAME_TEMPLATE: "Final[str]" = "metrics-{0}_{1}.csv"
COMMAND_TXT_FILENAME_TEMPLATE: "Final[str]" = "command-{0}_{1}.txt"
COMMAND_JSON_FILENAME_TEMPLATE: "Final[str]" = "command-{0}_{1}.json"

# Frictionless data schemas, etc...
METRICS_SCHEMA_FILENAME: "Final[str]" = "treecript_metrics.tableschema.json"
AGGREGATION_METRICS_SCHEMA_FILENAME: "Final[str]" = (
    "treecript_aggregation_metrics.tableschema.json"
)
PIDS_SCHEMA_FILENAME: "Final[str]" = "treecript_pids.tableschema.json"
STATISTICS_SCHEMA_FILENAME: "Final[str]" = "treecript_statistics.tableschema.json"
DATAPACKAGE_FILENAME: "Final[str]" = "datapackage.json"
DATAPACKAGE_SPEC_VERSION = "2.0"


class SchemaMetadataDetails(NamedTuple):
    id: "str"
    name: "str"
    version: "str"


DATAPACKAGE_SchemaDetails = SchemaMetadataDetails(
    id=f"https://datapackage.org/profiles/{DATAPACKAGE_SPEC_VERSION}/datapackage.json",
    name="Data Package Schema",
    version=DATAPACKAGE_SPEC_VERSION,
)

TABLESCHEMA_SchemaDetails = SchemaMetadataDetails(
    id=f"https://datapackage.org/profiles/{DATAPACKAGE_SPEC_VERSION}/tableschema.json",
    name="Data Package Table Schema",
    version=DATAPACKAGE_SPEC_VERSION,
)

DATAPACKAGE_FILE2SCHEMA: "Mapping[str, SchemaMetadataDetails]" = {
    DATAPACKAGE_FILENAME: DATAPACKAGE_SchemaDetails,
    AGGREGATION_METRICS_SCHEMA_FILENAME: TABLESCHEMA_SchemaDetails,
    METRICS_SCHEMA_FILENAME: TABLESCHEMA_SchemaDetails,
    PIDS_SCHEMA_FILENAME: TABLESCHEMA_SchemaDetails,
    STATISTICS_SCHEMA_FILENAME: TABLESCHEMA_SchemaDetails,
}

INITIAL_RESOURCES: "Sequence[FrictionlessResource]" = (
    {
        "name": REFERENCE_PID_FILENAME,
        "path": REFERENCE_PID_FILENAME,
        "description": "PID of the root process being monitored",
        "mediatype": "text/plain",
    },
    {
        "name": SAMPLING_PERIOD_FILENAME,
        "path": SAMPLING_PERIOD_FILENAME,
        "description": "Sampling rate in seconds (usually 1)",
        "mediatype": "text/plain",
    },
    {
        "name": SAMPLING_SESSION_FILENAME,
        "path": SAMPLING_SESSION_FILENAME,
        "description": "A unique id of the sampling session (for future integration of distributed metrics)",
        "mediatype": "text/plain",
    },
    {
        "name": PIDS_FILENAME,
        "path": PIDS_FILENAME,
        "description": "Table of all spawned processes with timestamps and parent PIDs",
        "format": "csv",
        "mediatype": "text/tab-separated-values",
        "dialect": {
            "delimiter": "\t",
            "lineTerminator": "\n",
        },
    },
    {
        "name": AGGREGATION_METRICS_FILENAME,
        "path": AGGREGATION_METRICS_FILENAME,
        "description": "Time series of aggregated metrics across all processes",
        "format": "csv",
        "mediatype": "text/tab-separated-values",
        "dialect": {
            "delimiter": "\t",
            "lineTerminator": "\n",
        },
    },
    {
        "name": CPU_DETAILS_FILENAME,
        "path": CPU_DETAILS_FILENAME,
        "description": "Physical CPU information from `/proc/cpuinfo`",
        "mediatype": "application/json",
    },
    {
        "name": CORE_AFFINITY_FILENAME,
        "path": CORE_AFFINITY_FILENAME,
        "description": "Processor-to-core-to-CPU mapping derived from `/proc/cpuinfo`",
        "mediatype": "application/json",
    },
)


METRICS_SCHEMA: "FrictionlessDataPackage" = {
    "$schema": DATAPACKAGE_FILE2SCHEMA[METRICS_SCHEMA_FILENAME].id,
    "version": "1.0.1",
    "created": "2025-05-22T02:34:42+02:00",
    "lastModified": "2025-06-10T02:12:53+02:00",
    "fields": [
        {
            "name": "Time",
            "type": "datetime",
            "description": "Sample timestamp",
            "constraints": {"required": True},
        },
        {
            "name": "PID",
            "type": "integer",
            "description": "Process ID",
            "constraints": {"required": True, "minimum": 1},
        },
        {
            "name": "Virt",
            "type": "integer",
            "description": "Virtual memory size (matches `top` VIRT)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "Res",
            "type": "integer",
            "description": "Resident set size — non-swapped physical memory (matches `top` RES)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "CPU",
            "type": "number",
            "description": "CPU utilization as a percentage (can exceed 100% for multithreaded processes)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "Memory",
            "type": "number",
            "description": "RSS memory as a percentage of total physical system memory",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "TCP Connections",
            "type": "integer",
            "description": "Number of open TCP connections",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "Thread Count",
            "type": "integer",
            "description": "Number of threads (non-cumulative)",
            "constraints": {"required": True, "minimum": 1},
        },
        {
            "name": "User",
            "type": "number",
            "description": "Time spent in user mode (seconds)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "System",
            "type": "number",
            "description": "Time spent in kernel mode (seconds)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "Children_User",
            "type": "number",
            "description": "User time of child processes (always 0 on Windows/macOS)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "Children_System",
            "type": "number",
            "description": "System time of child processes (always 0 on Windows/macOS)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "IO",
            "type": "number",
            "description": "Time waiting for blocking I/O (Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "uss",
            "type": "integer",
            "description": "Unique Set Size — memory freed if this process terminated now",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "swap",
            "type": "integer",
            "description": "Memory swapped out to disk",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "processor_num",
            "type": "integer",
            "description": "Number of unique CPU processors used",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "core_num",
            "type": "integer",
            "description": "Number of unique CPU cores used",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "cpu_num",
            "type": "integer",
            "description": "Number of unique physical CPUs used",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "processor_ids",
            "type": "list",
            "description": "IDs of CPU processors used (space-separated)",
            "itemType": "integer",
            "delimiter": " ",
            "constraints": {"required": True, "minLength": 1},
        },
        {
            "name": "core_ids",
            "type": "list",
            "description": "IDs of CPU cores used (space-separated)",
            "itemType": "integer",
            "delimiter": " ",
            "constraints": {"required": True, "minLength": 1},
        },
        {
            "name": "cpu_ids",
            "type": "list",
            "description": "IDs of physical CPUs used (space-separated)",
            "itemType": "integer",
            "delimiter": " ",
            "constraints": {"required": True, "minLength": 1},
        },
        {
            "name": "process_status",
            "type": "string",
            "description": "Process status string (e.g. `sleeping`, `running`, etc...)",
            "constraints": {"required": True},
        },
        {
            "name": "read_count",
            "type": "integer",
            "description": "Cumulative number of read syscalls",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "write_count",
            "type": "integer",
            "description": "Cumulative number of write syscalls",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "read_bytes",
            "type": "integer",
            "description": "Bytes physically read from disk (cumulative)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "write_bytes",
            "type": "integer",
            "description": "Bytes physically written to disk (cumulative)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "read_chars",
            "type": "integer",
            "description": "Bytes passed to read syscalls (cumulative, Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "write_chars",
            "type": "integer",
            "description": "Bytes passed to write syscalls (cumulative, Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
    ],
    "uniqueKeys": [["Time", "PID"]],
    "fieldsMatch": "subset",
    "foreignKeys": [
        {"fields": ["PID"], "reference": {"resource": PIDS_FILENAME, "fields": ["PID"]}}
    ],
}

AGGREGATION_METRICS_SCHEMA: "FrictionlessDataPackage" = {
    "$schema": DATAPACKAGE_FILE2SCHEMA[AGGREGATION_METRICS_SCHEMA_FILENAME].id,
    "version": "1.0.0",
    "created": "2025-05-22T02:34:42+02:00",
    "lastModified": "2025-05-22T02:34:42+02:00",
    "fields": [
        {
            "name": "Time",
            "type": "datetime",
            "title": "Timestamp",
            "description": "Sample time",
            "constraints": {"required": True, "unique": True},
        },
        {
            "name": "numpids",
            "type": "integer",
            "title": "Number of PIDs",
            "description": "Processes monitored at that moment",
            "constraints": {"required": True, "minimum": 1},
        },
        {
            "name": "numthreads",
            "type": "integer",
            "title": "Threads",
            "description": "Total thread count",
            "constraints": {"required": True, "minimum": 1},
        },
        {
            "name": "maxprocessors",
            "type": "integer",
            "title": "Processors",
            "description": "Number of distinct CPU processors in use",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "maxcores",
            "type": "integer",
            "title": "Cores",
            "description": "Number of distinct CPU cores in use",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "maxcpus",
            "type": "integer",
            "title": "Physical CPUs",
            "description": "Number of distinct physical CPUs in use",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "cpu_ids",
            "type": "list",
            "title": "CPU IDs",
            "description": "IDs of physical CPUs used (space-separated)",
            "itemType": "integer",
            "delimiter": " ",
            "constraints": {"required": True, "minLength": 1},
        },
        {
            "name": "sumuss",
            "type": "integer",
            "title": "User memory",
            "description": "Total user memory across all processes",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sumswap",
            "type": "integer",
            "title": "Swap memory",
            "description": "Total swap memory across all processes",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sum_read_count",
            "type": "integer",
            "title": "Read ops",
            "description": "Total read operations",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sum_write_count",
            "type": "integer",
            "title": "Write ops",
            "description": "Total write operations",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sum_read_bytes",
            "type": "integer",
            "title": "Read bytes",
            "description": "Bytes physically read",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sum_write_bytes",
            "type": "integer",
            "title": "Write bytes",
            "description": "Bytes physically written",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sum_read_chars",
            "type": "integer",
            "title": "Read chars",
            "description": "Bytes passed to read syscalls (cumulative, Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "sum_write_chars",
            "type": "integer",
            "title": "Write chars",
            "description": "Bytes passed to write syscalls (cumulative, Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
    ],
    "uniqueKeys": [["Time"]],
    "fieldsMatch": "subset",
}

PIDS_SCHEMA: "FrictionlessDataPackage" = {
    "$schema": DATAPACKAGE_FILE2SCHEMA[PIDS_SCHEMA_FILENAME].id,
    "version": "1.0.0",
    "created": "2025-05-22T02:34:42+02:00",
    "lastModified": "2025-05-22T02:34:42+02:00",
    "fields": [
        {
            "name": "Time",
            "type": "datetime",
            "description": "Timestamp of the first sample about this process",
            "constraints": {"required": True},
        },
        {
            "name": "PID",
            "type": "integer",
            "description": "Process ID",
            "constraints": {"required": True, "minimum": 1},
        },
        {
            "name": "create_time",
            "type": "number",
            "description": "The creation timestamp of the process, in UNIX time",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "PPID",
            "type": "integer",
            "description": "Parent process ID within the sampling session",
            "constraints": {"minimum": 1},
            "missingValues": ["-"],
        },
        {
            "name": "ppid_create_time",
            "type": "number",
            "description": "The creation timestamp of the parent process within the sampling session, in UNIX time",
            "constraints": {"minimum": 0},
            "missingValues": ["-"],
        },
    ],
    "primaryKey": [
        "PID",
        "create_time",
    ],
    "fieldsMatch": "subset",
    "foreignKeys": [{"fields": ["PPID"], "reference": {"fields": ["PID"]}}],
}

STATISTICS_SCHEMA: "Mapping[str, Union[str, Sequence[Union[str,Sequence[str],Mapping[str, Any]]]]]" = {
    "$schema": DATAPACKAGE_FILE2SCHEMA[STATISTICS_SCHEMA_FILENAME].id,
    "version": "1.0.0",
    "created": "2026-12-09T15:42:13.310754745+01:00",
    "lastModified": "2026-12-09T15:42:13.310754745+01:00",
    "fields": [
        {
            "name": "native_id",
            "type": "integer",
            "description": "Process ID",
            "constraints": {"required": True, "minimum": 1},
        },
        {
            "name": "name",
            "type": "string",
            "description": "Process name",
            "constraints": {"required": True},
        },
        {
            "name": "start",
            "type": "datetime",
            "description": "When the process started (ISO-8601)",
            "constraints": {"required": True},
        },
        {
            "name": "complete",
            "type": "datetime",
            "description": "When the process last sample was gathered (ISO-8601)",
            "constraints": {"required": True},
        },
        {
            "name": "realtime",
            "type": "number",
            "description": "Time from when the process started to when the last metric was gathered (seconds)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "%cpu",
            "type": "number",
            "description": "Mean percentage of CPU",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "%mem",
            "type": "number",
            "description": "Mean percentage of memory",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "rss",
            "type": "number",
            "description": "Mean RSS memory along the gathered samples (bytes)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "vmem",
            "type": "number",
            "description": "Mean virtual memory along the gathered samples (bytes)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "peak_rss",
            "type": "integer",
            "description": "Max RSS memory along the gathered samples (bytes)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "peak_vmem",
            "type": "integer",
            "description": "Max virtual memory along the gathered samples (bytes)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "rchar",
            "type": "integer",
            "description": "Bytes passed to read syscalls (cumulative, Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "wchar",
            "type": "integer",
            "description": "Bytes passed to write syscalls (cumulative, Linux only)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "syscr",
            "type": "integer",
            "description": "Cumulative number of read syscalls",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "syscw",
            "type": "integer",
            "description": "Cumulative number of write syscalls",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "read_bytes",
            "type": "integer",
            "description": "Bytes physically read from disk (cumulative)",
            "constraints": {"required": True, "minimum": 0},
        },
        {
            "name": "write_bytes",
            "type": "integer",
            "description": "Bytes physically written to disk (cumulative)",
            "constraints": {"required": True, "minimum": 0},
        },
    ],
    "primaryKey": [
        "native_id",
        "start",
    ],
    "fieldsMatch": "subset",
    "foreignKeys": [
        {
            "fields": ["native_id"],
            "reference": {"resource": PIDS_FILENAME, "fields": ["PID"]},
        }
    ],
}

DEFAULT_DATAPACKAGE_LICENSES = [
    {
        "name": "CC-BY-SA-4.0",
        "path": "https://creativecommons.org/licenses/by-sa/4.0/",
        "title": "Creative Commons Attribution-ShareAlike 4.0 International",
    },
]

logger = logging.getLogger(__name__)


def parse_cpuinfo(
    cpuinfo_filename: "str" = "/proc/cpuinfo",
) -> "Tuple[Mapping[str, CPUInfo], Mapping[str, Tuple[str, str]]]":
    kvsplitter = re.compile(r"\s*:\s*")

    entries = []
    curr_entry: "CPUInfo" = dict()
    cpu_hash: "MutableMapping[str, CPUInfo]" = {}
    processor2corecpu: "MutableMapping[str, Tuple[str, str]]" = {}
    with open(cpuinfo_filename, mode="r", encoding="latin1") as cH:
        for line in cH:
            line = line.rstrip("\n")
            tokens = kvsplitter.split(line)
            if len(tokens) < 2:
                entries.append(curr_entry)
                physical_id = curr_entry.get("physical id")
                assert isinstance(physical_id, str)
                processor = curr_entry.get("processor")
                assert isinstance(processor, str)
                if physical_id in cpu_hash:
                    curr_cpu = cpu_hash[physical_id]
                else:
                    curr_cpu = copy.copy(curr_entry)
                    curr_cpu["processors"] = []
                    cpu_hash[physical_id] = curr_cpu
                curr_cpu["processors"].append(processor)
                core_id = curr_entry.get("core id")
                assert isinstance(core_id, str)
                processor2corecpu[processor] = (physical_id, core_id)
                curr_entry = dict()
            else:
                curr_entry[tokens[0]] = tokens if len(tokens) > 2 else tokens[1]
    if curr_entry:
        entries.append(curr_entry)
        physical_id = curr_entry.get("physical id")
        assert isinstance(physical_id, str)
        processor = curr_entry.get("processor")
        assert isinstance(processor, str)
        if physical_id in cpu_hash:
            curr_cpu = cpu_hash[physical_id]
        else:
            curr_cpu = copy.copy(curr_entry)
            curr_cpu["processors"] = []
        curr_cpu["processors"].append(processor)
        core_id = curr_entry.get("core id")
        assert isinstance(core_id, str)
        processor2corecpu[processor] = (physical_id, core_id)

    return cpu_hash, processor2corecpu


def write_statistics_to_stream(
    pfH: "IO[str]", sfH: "IO[str]", dir_name: "pathlib.Path"
) -> "None":
    """
    Derive `statistics.tsv` content from the contents of all the `metrics-{pid}-{create_time}.csv` files
    """
    # In order to assure reading it from the beginning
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
        command_json = dir_name / COMMAND_JSON_FILENAME_TEMPLATE.format(
            native_id, create_time_epoc
        )
        with command_json.open(mode="r", encoding="utf-8") as cjH:
            cmdline = json.load(cjH)
            assert isinstance(cmdline, list) and len(cmdline) > 0

        name: "str" = cmdline[0]

        # Getting the other values
        csv_filename = dir_name / METRICS_CSV_FILENAME_TEMPLATE.format(
            native_id, create_time_epoc
        )

        with csv_filename.open(mode="r", encoding="utf-8", newline="") as cfH:
            metrics_reader = csv.reader(cfH, delimiter=",")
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


def write_statistics(
    pids_filename: "pathlib.Path", dir_name: "Optional[pathlib.Path]" = None
) -> "FrictionlessResource":
    """
    Derive `statistics.tsv` from the contents of all the `metrics-{pid}-{create_time}.csv` files
    """
    if dir_name is None:
        dir_name = pids_filename.parent

    statistics_filename = dir_name / STATISTICS_FILENAME

    with (
        pids_filename.open(mode="r", encoding="utf-8", newline="") as pfH,
        statistics_filename.open(mode="w", encoding="utf-8") as sfH,
    ):
        write_statistics_to_stream(pfH, sfH, dir_name)

    statistics_schema_filename = dir_name / STATISTICS_SCHEMA_FILENAME
    with statistics_schema_filename.open(mode="w", encoding="utf-8") as msF:
        json.dump(STATISTICS_SCHEMA, msF, indent=4, sort_keys=True)

    return {
        "name": statistics_filename.name,
        "path": statistics_filename.name,
        "description": "Statistics (`statistics.tsv`, column name compatible with Nextflow)",
        "format": "csv",
        "mediatype": "text/tab-separated-values",
        "dialect": {
            "delimiter": "\t",
            "lineTerminator": "\n",
        },
        "schema": STATISTICS_SCHEMA_FILENAME,
    }
