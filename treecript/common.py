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
import logging
import re
from typing import (
    NamedTuple,
    TYPE_CHECKING,
)

if TYPE_CHECKING:
    from typing import (
        Any,
        Final,
        Mapping,
        MutableMapping,
        Sequence,
        Tuple,
        Union,
    )

    from typing_extensions import (
        TypeAlias,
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

METRICS_CSV_FILENAME_TEMPLATE: "Final[str]" = "metrics-{0}_{1}.csv"
COMMAND_TXT_FILENAME_TEMPLATE: "Final[str]" = "command-{0}_{1}.txt"
COMMAND_JSON_FILENAME_TEMPLATE: "Final[str]" = "command-{0}_{1}.json"

# Frictionless data schemas, etc...
METRICS_SCHEMA_FILENAME: "Final[str]" = "treecript_metrics.tableschema.json"
AGGREGATION_METRICS_SCHEMA_FILENAME: "Final[str]" = (
    "treecript_aggregation_metrics.tableschema.json"
)
PIDS_SCHEMA_FILENAME: "Final[str]" = "treecript_pids.tableschema.json"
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
}

METRICS_SCHEMA: "Mapping[str, Union[str, Sequence[Union[str,Sequence[str],Mapping[str, Any]]]]]" = {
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

AGGREGATION_METRICS_SCHEMA: "Mapping[str, Union[str, Sequence[Union[str,Sequence[str],Mapping[str, Any]]]]]" = {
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

PIDS_SCHEMA: "Mapping[str, Union[str, Sequence[Union[str,Sequence[str],Mapping[str, Any]]]]]" = {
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
