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

import argparse
import datetime
import logging
import pathlib
import sys
import urllib.parse

from typing import (
    cast,
    TYPE_CHECKING,
    TypedDict,
)

if TYPE_CHECKING:
    from typing import (
        Any,
        Final,
        Mapping,
        Optional,
        Sequence,
        Set,
        Tuple,
    )

    import pandas.core.series

    from .common import (
        SchemaMetadataDetails,
    )

    from .parser import (
        MetricsParserResult,
    )

    import rocrate.model.file

from pandas import isna as pandas_isna

import rocrate.model.creativework
import rocrate.model.contextentity
import rocrate.rocrate

from . import __version__ as treecript_version

from .common import (
    AGGREGATION_METRICS_SCHEMA,
    AGGREGATION_METRICS_SCHEMA_FILENAME,
    AGGREGATION_METRICS_FILENAME,
    CORE_AFFINITY_FILENAME,
    CPU_DETAILS_FILENAME,
    DATAPACKAGE_FILE2SCHEMA,
    DATAPACKAGE_FILENAME,
    DATAPACKAGE_SPEC_VERSION,
    DEFAULT_DATAPACKAGE_LICENSES,
    METRICS_SCHEMA_FILENAME,
    PARENT_SAMPLING_SESSION_FILENAME,
    PIDS_FILENAME,
    PIDS_SCHEMA,
    PIDS_SCHEMA_FILENAME,
    REFERENCE_PID_FILENAME,
    SAMPLING_PERIOD_FILENAME,
    SAMPLING_SESSION_FILENAME,
    STATISTICS_FILENAME,
    STATISTICS_SCHEMA,
    STATISTICS_SCHEMA_FILENAME,
)

from .parser import (
    metrics_parser,
)

WRROC_CONTEXT: "Final[str]" = "https://w3id.org/ro/terms/workflow-run/context"
SCHEMA_ORG_NAMESPACE: "Final[str]" = "http://schema.org/"

logger = logging.getLogger(__name__)

TREECRIPT_SKIPPABLE = set(["Time", "PID"])

# UN/CEFACT Common Codes
# See https://unece.org/sites/default/files/2023-10/rec20_Rev17e-2021.xlsx
# Obtained from https://unece.org/trade/uncefact/cl-recommendations
# at Rec 20 – Codes for Units of Measure Used in International Trade dropdown
TREECRIPT_UNITS_MAPPING_OLD = {
    # "PID"
    "Virt": "AD",  # code for byte
    "Res": "AD",
    "CPU": "P1",  # code for percent
    "Memory": "P1",
    # "TCP Connections"
    # "Thread Count"
    "User": "P1",
    "System": "P1",
    "Children_User": "P1",
    "Children_System": "P1",
    "IO": "P1",
    "uss": "AD",
    "swap": "AD",
    # "processor_num"
    # "core_num"
    # "cpu_num"
    # "cpu_ids"
    # "process_status"
    # "read_count"
    # "write_count"
    "read_bytes": "AD",
    "write_bytes": "AD",
    "read_chars": "AD",
    "write_chars": "AD",
}


class UnitMapping(TypedDict):
    propertyID: "str"
    unitCode: "Optional[str]"
    additionalType: "str"
    csvw_datatype: "str"


TREECRIPT_UNITS_MAPPING: "Mapping[str, UnitMapping]" = {
    "Time": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#time",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "dateTimeStamp",
    },
    "sampling_session_id": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#sampling_session_id",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "parent_sampling_session_id": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#sampling_session_id",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "PID": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#pid",
        "unitCode": None,
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "PPID": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#pid",
        "unitCode": None,
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "Virt": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#virt",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "Res": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#res",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "CPU": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#cpu",
        "unitCode": "http://qudt.org/vocab/unit/PERCENT",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "Memory": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#memory",
        "unitCode": "http://qudt.org/vocab/unit/PERCENT",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "TCP Connections": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#tcp_connections",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "Thread Count": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#thread_count",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "User": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#user",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "System": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#system",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "Children_User": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#children_user",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "Children_System": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#children_system",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "IO": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#io",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "uss": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#uss",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "swap": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#swap",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "processor_num": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#processor_num",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "core_num": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#core_num",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "cpu_num": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#cpu_num",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "processor_ids": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#processor_ids",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "core_ids": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#core_ids",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "cpu_ids": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#cpu_ids",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "process_status": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#process_status",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "read_count": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#read_count",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "write_count": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#write_count",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "read_bytes": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#read_bytes",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "write_bytes": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#write_bytes",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "read_chars": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#read_chars",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "write_chars": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#write_chars",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    # These are specific from the pids schema
    "create_time": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#create_time",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "ppid_create_time": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#create_time",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    # These are specific from the aggregation_metrics schema
    "numpids": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#numpids",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "numthreads": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#numthreads",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "maxprocessors": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#maxprocessors",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "maxcores": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#maxcores",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "maxcpus": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#maxcpus",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sumuss": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#uss",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sumswap": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#swap",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sum_read_count": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#read_count",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sum_write_count": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#write_count",
        "unitCode": "http://qudt.org/vocab/unit/CountingUnit",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sum_read_bytes": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#read_bytes",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sum_write_bytes": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#write_bytes",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sum_read_chars": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#read_chars",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "sum_write_chars": {
        "propertyID": "https://w3id.org/ro/terms/treecript-metrics#write_chars",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    # These are specific from statistics.tsv
    "native_id": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#native_id",
        "unitCode": None,
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "name": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#name",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "string",
    },
    "start": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#start",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "dateTimeStamp",
    },
    "complete": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#complete",
        "unitCode": None,
        "additionalType": "String",
        "csvw_datatype": "dateTimeStamp",
    },
    "realtime": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#realtime",
        "unitCode": "http://qudt.org/vocab/unit/SEC",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "%cpu": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#cpu",
        "unitCode": "http://qudt.org/vocab/unit/PERCENT",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "%mem": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#mem",
        "unitCode": "http://qudt.org/vocab/unit/PERCENT",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "rss": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#rss",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "vmem": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#vmem",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Float",
        "csvw_datatype": "float",
    },
    "peak_rss": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#peak_rss",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "peak_vmem": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#peak_vmem",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "rchar": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#rchar",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "wchar": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#wchar",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "syscr": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#syscr",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
    "syscw": {
        "propertyID": "https://docs.seqera.io/nextflow/reference/config/trace#syscw",
        "unitCode": "http://qudt.org/vocab/unit/BYTE",
        "additionalType": "Integer",
        "csvw_datatype": "integer",
    },
}


def create_property_value(
    wrroc: "rocrate.rocrate.ROCrate",
    name: "str",
    value: "Any",
    the_id: "Optional[str]" = None,
) -> "rocrate.model.contextentity.ContextEntity":
    metric: "Optional[rocrate.model.contextentity.ContextEntity]" = None
    if the_id is not None:
        metric = cast(
            "Optional[rocrate.model.contextentity.ContextEntity]",
            wrroc.dereference(the_id),
        )
    if metric is None:
        metric = rocrate.model.contextentity.ContextEntity(
            wrroc,
            the_id,
            properties={
                "@type": "PropertyValue",
                "name": name,
                "value": str(value),
            },
        )
        wrroc.add(metric)

        mapping = TREECRIPT_UNITS_MAPPING.get(name)
        if mapping is not None:
            property_id = mapping["propertyID"]
            metric.append_to("propertyID", property_id, compact=True)

            unit_code = mapping.get("unitCode")
            if unit_code is not None:
                metric.append_to("unitCode", unit_code, compact=True)

            additional_type = mapping.get("additionalType")
            if additional_type is not None:
                metric.append_to("additionalType", additional_type, compact=True)

    return metric


METRICS_TABLESCHEMA_ID: "Final[str]" = "#treecript_metrics_csvw_tableSchema_metrics"
PIDS_TABLESCHEMA_ID: "Final[str]" = "#treecript_metrics_csvw_tableSchema_pids"
AGGREGATION_METRICS_TABLESCHEMA_ID: "Final[str]" = (
    "#treecript_metrics_csvw_tableSchema_aggregation_metrics"
)
STATISTICS_TABLESCHEMA_ID: "Final[str]" = (
    "#treecript_metrics_csvw_tableSchema_statistics"
)


def create_action_tool_execution(
    wrroc: "rocrate.rocrate.ROCrate",
    pid_row: "pandas.core.series.Series[Any]",
    statistics_row: "pandas.core.series.Series[Any]",
    mpr: "MetricsParserResult",
    skippable_metric: "Set[str]" = TREECRIPT_SKIPPABLE,
) -> "Tuple[rocrate.model.contextentity.ContextEntity, rocrate.model.contextentity.ContextEntity]":
    start_action = (
        datetime.datetime.fromtimestamp(pid_row.create_time).astimezone().isoformat()
    )
    canonical_node_label = (
        urllib.parse.quote(mpr.sampling_session_id)
        + "_"
        + urllib.parse.quote(pid_row.node)
    )
    action = rocrate.model.contextentity.ContextEntity(
        wrroc,
        "#" + canonical_node_label + "_CreateAction_tool_execution",
        properties={
            "@type": "CreateAction",
            "name": f"Process {pid_row.PID} started at {start_action} in sampling session {mpr.sampling_session_id}",
            "description": " ".join(pid_row.full_command),
            "startTime": start_action,
            # "endTime": "",
        },
    )
    wrroc.add(action)

    pid_metric = create_property_value(wrroc, "PID", pid_row.PID)
    ppid_metric = create_property_value(wrroc, "PPID", pid_row.PPID)
    # sampling session id
    wrroc_sampling_session_id = "#sampling_session_" + mpr.sampling_session_id
    sampling_session_id_metric = create_property_value(
        wrroc,
        "sampling_session_id",
        mpr.sampling_session_id,
        the_id=wrroc_sampling_session_id,
    )
    initial_metrics = [pid_metric, ppid_metric, sampling_session_id_metric]
    if mpr.parent_sampling_session_id is not None:
        parent_sampling_session_id_metric = create_property_value(
            wrroc, "parent_sampling_session_id", mpr.parent_sampling_session_id
        )
        initial_metrics.append(parent_sampling_session_id_metric)

    # Now, the nextflow compatible metrics
    for name, value in statistics_row.items():
        stat_metric = create_property_value(wrroc, str(name), value)
        initial_metrics.append(stat_metric)

    action.append_to("resourceUsage", initial_metrics, compact=True)

    assert len(pid_row.full_command) > 0
    sa_id = "#" + canonical_node_label + "_SoftwareApplication"
    software_application = wrroc.add(
        rocrate.model.contextentity.ContextEntity(
            wrroc,
            sa_id,
            properties={
                "@type": "SoftwareApplication",
                "name": pid_row.full_command[0],
            },
        )
    )
    action.append_to("instrument", software_application, compact=True)

    # action_series = rocrate.model.contextentity.ContextEntity(
    #     wrroc,
    #     "#series_" + canonical_node_label,
    #     properties={
    #         "@type": "EventSeries",
    #         "about": action,
    #         "startDate": start_action,
    #     },
    # )
    # wrroc.add(action_series)
    # action.append_to("subjectOf", action_series, compact=True)
    #
    # for index, row in pid_row.full_stats.iterrows():
    #     i_event = rocrate.model.contextentity.ContextEntity(
    #         wrroc,
    #         f"#event_{index}_{canonical_node_label}",
    #         properties={
    #             "@type": ["InstantaneousEvent", "Event"],
    #             "superEvent": action_series,
    #             "source": action,
    #             "timestamp": row.Time.to_pydatetime().astimezone().isoformat(),
    #         },
    #     )
    #     wrroc.add(i_event)
    #     action_series.append_to("subEvent", i_event, compact=True)
    #
    #     # Now, the metrics
    #     metrics = []
    #     for name, value in row.items():
    #         if name in skippable_metric:
    #             continue
    #
    #         metric = create_property_value(wrroc, name, value)
    #         metrics.append(metric)
    #
    #     if len(metrics) > 0:
    #         i_event.append_to("data", metrics, compact=True)

    return action, software_application


def add_csvw_table_schema(
    wrroc: "rocrate.rocrate.ROCrate", tableschema_id: "str", colnames: "Sequence[str]"
) -> "rocrate.model.contextentity.ContextEntity":
    # Append table_schema only once
    table_schema = cast(
        "Optional[rocrate.model.contextentity.ContextEntity]",
        wrroc.dereference(tableschema_id),
    )
    if table_schema is None:
        # First, empty declaration
        table_schema = wrroc.add(
            rocrate.model.contextentity.ContextEntity(
                wrroc,
                identifier=tableschema_id,
                properties={
                    "@type": "csvw:Schema",
                },
            )
        )

        # Now, the column declaration
        for colname in colnames:
            mapping = TREECRIPT_UNITS_MAPPING.get(colname)
            if mapping is not None:
                col_decl = wrroc.add(
                    rocrate.model.contextentity.ContextEntity(
                        wrroc,
                        identifier=tableschema_id + "_" + urllib.parse.quote(colname),
                        properties={
                            "csvw:name": colname,
                            "csvw:label": colname,
                            "csvw:propertyUrl": mapping["propertyID"],
                            "csvw:description": "See " + mapping["propertyID"],
                            "csvw:datatype": mapping.get("csvw_datatype", "string"),
                            "@type": "csvw:Column",
                        },
                    )
                )
                table_schema.append_to("csvw:columns", col_decl, compact=True)
            else:
                logger.warning(f"FIXME: No matching for column {colname}")

    return table_schema


def add_metrics_csvw_table(
    wrroc: "rocrate.rocrate.ROCrate",
    pid_row: "pandas.core.series.Series[Any]",
    mpr: "MetricsParserResult",
    sampling_session_dir: "rocrate.model.dataset.Dataset",
) -> "rocrate.model.file.File":
    # table_schema_id should be either METRICS_TABLESCHEMA_ID,
    # PIDS_TABLESCHEMA_ID or AGGREGATION_METRICS_TABLESCHEMA_ID
    start_action = (
        datetime.datetime.fromtimestamp(pid_row.create_time).astimezone().isoformat()
    )

    # Append table_schema only once
    csvw_table_schema = add_csvw_table_schema(
        wrroc, METRICS_TABLESCHEMA_ID, pid_row.full_stats.columns.values
    )

    # Append tablegroup only once
    tablegroup_id = (
        METRICS_TABLESCHEMA_ID + "_" + urllib.parse.quote(mpr.sampling_session_id)
    )
    tablegroup = cast(
        "Optional[rocrate.model.contextentity.ContextEntity]",
        wrroc.dereference(tablegroup_id),
    )
    if tablegroup is None:
        # First, empty declaration
        tablegroup = wrroc.add(
            rocrate.model.contextentity.ContextEntity(
                wrroc,
                tablegroup_id,
                properties={
                    "@type": [
                        "Collection",
                        "csvw:TableGroup",
                    ],
                },
            )
        )

        sampling_session_dir.append_to("hasPart", tablegroup, compact=True)

    basefile = sampling_session_dir.id
    the_file_id = f"{basefile}/{pid_row.metrics_csv_filename}"
    the_file = wrroc.add_file(
        source=mpr.series_dataset / pid_row.metrics_csv_filename,
        dest_path=the_file_id,
        properties={
            "name": f"Metrics in CSV format for process {pid_row.PID} started at {start_action} in sampling session {mpr.sampling_session_id}",
            "encodingFormat": "text/csv",
            "@type": [
                "File",
                "csvw:Table",
            ],
        },
        record_size=True,
    )
    the_file.append_to("conformsTo", csvw_table_schema, compact=True)
    the_file.append_to("csvw:url", the_file.id, compact=True)
    the_file.append_to("csvw:tableSchema", csvw_table_schema, compact=True)

    datapackage_schema_file = wrroc.dereference(f"{basefile}/{METRICS_SCHEMA_FILENAME}")
    if datapackage_schema_file is not None:
        the_file.append_to("conformsTo", datapackage_schema_file, compact=True)

    tablegroup.append_to("csvw:tables", the_file, compact=True)
    tablegroup.append_to("hasPart", the_file, compact=True)

    # Last, accessory files
    cmd_txt_file = wrroc.add_file(
        source=mpr.series_dataset / pid_row.command_txt_filename,
        dest_path=f"{basefile}/{pid_row.command_txt_filename}",
        properties={
            "name": f"Command line in raw format for process {pid_row.PID} started at {start_action} in sampling session {mpr.sampling_session_id}",
            "encodingFormat": "text/plain",
        },
        record_size=True,
    )
    sampling_session_dir.append_to("hasPart", cmd_txt_file, compact=True)

    cmd_json_file = wrroc.add_file(
        source=mpr.series_dataset / pid_row.command_json_filename,
        dest_path=f"{basefile}/{pid_row.command_json_filename}",
        properties={
            "name": f"Command line in JSON format for process {pid_row.PID} started at {start_action} in sampling session {mpr.sampling_session_id}",
            "encodingFormat": "application/json",
        },
        record_size=True,
    )
    sampling_session_dir.append_to("hasPart", cmd_json_file, compact=True)

    return the_file


def add_csvw_tablegroup(
    wrroc: "rocrate.rocrate.ROCrate",
    mpr: "MetricsParserResult",
    csvfile: "str",
    tableschema_id: "str",
    datapackage_schema_filename: "str",
    colnames: "Sequence[str]",
    sampling_session_dir: "rocrate.model.dataset.Dataset",
) -> "rocrate.model.file.File":
    # tableschema_id should be either METRICS_TABLESCHEMA_ID,
    # PIDS_TABLESCHEMA_ID, AGGREGATION_METRICS_TABLESCHEMA_ID
    # or STATISTICS_TABLESCHEMA_ID

    # Append table_schema only once
    table_schema = add_csvw_table_schema(wrroc, tableschema_id, colnames)

    # Append tablegroup only once
    tablegroup_id = tableschema_id + "_" + urllib.parse.quote(mpr.sampling_session_id)
    tablegroup = cast(
        "Optional[rocrate.model.contextentity.ContextEntity]",
        wrroc.dereference(tablegroup_id),
    )
    if tablegroup is None:
        # First, empty declaration
        tablegroup = wrroc.add(
            rocrate.model.contextentity.ContextEntity(
                wrroc,
                tablegroup_id,
                properties={
                    "@type": [
                        "Collection",
                        "csvw:TableGroup",
                    ],
                },
            )
        )

        sampling_session_dir.append_to("hasPart", tablegroup, compact=True)

    basefile = sampling_session_dir.id
    the_file = wrroc.add_file(
        source=mpr.series_dataset / csvfile,
        dest_path=f"{basefile}/{csvfile}",
        properties={
            "name": f"Metrics {csvfile} in CSV format in sampling session {mpr.sampling_session_id}",
            "encodingFormat": "text/csv",
            "@type": [
                "File",
                "csvw:Table",
            ],
        },
        record_size=True,
    )

    the_file.append_to("conformsTo", table_schema, compact=True)

    datapackage_schema_conformance = cast(
        "Optional[rocrate.model.file.File]",
        wrroc.dereference(f"{basefile}/{datapackage_schema_filename}"),
    )
    if datapackage_schema_conformance is not None:
        the_file.append_to("conformsTo", datapackage_schema_conformance, compact=True)

    the_file.append_to("csvw:url", the_file.id, compact=True)
    the_file.append_to("csvw:tableSchema", table_schema, compact=True)

    tablegroup.append_to("csvw:tables", the_file, compact=True)
    tablegroup.append_to("hasPart", the_file, compact=True)

    return the_file


DATAPACKAGE_SPEC_URI: "Final[str]" = "https://datapackage.org/standard/data-package/"
TREECRIPT_SPEC_URI: "Final[str]" = (
    "https://github.com/inab/treecript/blob/exec/docs/metrics.md"
)


def describe_metrics_in_wrroc(
    wrroc: "rocrate.rocrate.ROCrate",
    mpr: "MetricsParserResult",
) -> "None":
    datapackage_base = f"metrics/{mpr.sampling_session_id}/"
    sampling_session_dir = cast(
        "Optional[rocrate.model.dataset.Dataset]", wrroc.dereference(datapackage_base)
    )
    if sampling_session_dir is None:
        datapackage_spec = cast(
            "Optional[rocrate.model.creativework.CreativeWork]",
            wrroc.dereference(DATAPACKAGE_SPEC_URI),
        )
        if datapackage_spec is None:
            datapackage_spec = rocrate.model.creativework.CreativeWork(
                wrroc,
                identifier=DATAPACKAGE_SPEC_URI,
                properties={
                    "name": "Data Package",
                    "version": DATAPACKAGE_SPEC_VERSION,
                },
            )

        treecript_spec = cast(
            "Optional[rocrate.model.creativework.CreativeWork]",
            wrroc.dereference(DATAPACKAGE_SPEC_URI),
        )
        if treecript_spec is None:
            treecript_spec = rocrate.model.creativework.CreativeWork(
                wrroc,
                identifier=TREECRIPT_SPEC_URI,
                properties={
                    "name": "Treecript output files specs",
                },
            )

        sampling_session_dir = wrroc.add_dataset(
            dest_path=datapackage_base,
            properties={
                "@type": [
                    "Dataset",
                ],
            },
        )
        sampling_session_dir.append_to("conformsTo", datapackage_spec, compact=True)
        sampling_session_dir.append_to("conformsTo", treecript_spec, compact=True)

    # Other files
    for file in (
        SAMPLING_SESSION_FILENAME,
        PARENT_SAMPLING_SESSION_FILENAME,
        REFERENCE_PID_FILENAME,
        SAMPLING_PERIOD_FILENAME,
        CPU_DETAILS_FILENAME,
        CORE_AFFINITY_FILENAME,
        METRICS_SCHEMA_FILENAME,
        PIDS_SCHEMA_FILENAME,
        AGGREGATION_METRICS_SCHEMA_FILENAME,
        STATISTICS_SCHEMA_FILENAME,
        DATAPACKAGE_FILENAME,
    ):
        local_file = mpr.series_dataset / file
        if local_file.exists():
            the_file = wrroc.add_file(
                source=local_file,
                dest_path=f"{datapackage_base}/{file}",
                properties={
                    "name": f"File {file} in sampling session {mpr.sampling_session_id}",
                    "encodingFormat": "application/json"
                    if file.endswith(".json")
                    else "text/plain",
                },
                record_size=True,
            )

            sampling_session_dir.append_to("hasPart", the_file, compact=True)

            metadata_details: "Optional[SchemaMetadataDetails]" = (
                DATAPACKAGE_FILE2SCHEMA.get(file)
            )
            if metadata_details is not None:
                conformance = cast(
                    "Optional[rocrate.model.creativework.CreativeWork]",
                    wrroc.dereference(metadata_details.id),
                )
                if conformance is None:
                    conformance = rocrate.model.creativework.CreativeWork(
                        wrroc,
                        identifier=metadata_details.id,
                        properties={
                            "name": metadata_details.name,
                            "version": metadata_details.version,
                        },
                    )

                the_file.append_to("conformsTo", conformance, compact=True)

    # pids.txt
    pids_cols = list(map(lambda f: f["name"], PIDS_SCHEMA["fields"]))
    add_csvw_tablegroup(
        wrroc,
        mpr,
        PIDS_FILENAME,
        PIDS_TABLESCHEMA_ID,
        PIDS_SCHEMA_FILENAME,
        pids_cols,
        sampling_session_dir,
    )
    # agg_metrics.tsv
    agg_metrics_cols = list(
        map(lambda f: f["name"], AGGREGATION_METRICS_SCHEMA["fields"])
    )
    add_csvw_tablegroup(
        wrroc,
        mpr,
        AGGREGATION_METRICS_FILENAME,
        AGGREGATION_METRICS_TABLESCHEMA_ID,
        AGGREGATION_METRICS_SCHEMA_FILENAME,
        agg_metrics_cols,
        sampling_session_dir,
    )
    # statistics.tsv
    statistics_filename = mpr.series_dataset / STATISTICS_FILENAME
    if statistics_filename.exists():
        statistics_cols = list(map(lambda f: f["name"], STATISTICS_SCHEMA["fields"]))
        add_csvw_tablegroup(
            wrroc,
            mpr,
            STATISTICS_FILENAME,
            STATISTICS_TABLESCHEMA_ID,
            STATISTICS_SCHEMA_FILENAME,
            statistics_cols,
            sampling_session_dir,
        )

    # First pass
    pairs = []
    assert mpr.statistics is not None
    for pid_tuple, statistics_tuple in zip(
        mpr.pids.iterrows(), mpr.statistics.iterrows()
    ):
        pid_row = pid_tuple[1]
        statistics_row = statistics_tuple[1]
        create_action, software_application = create_action_tool_execution(
            wrroc, pid_row, statistics_row, mpr
        )
        # This is the root
        if pid_row.PID == mpr.reference_pid:
            wrroc.root_dataset.append_to("mentions", create_action, compact=True)
        csv_file = add_metrics_csvw_table(wrroc, pid_row, mpr, sampling_session_dir)
        csv_file.append_to("about", create_action, compact=True)
        pairs.append((pid_row, create_action, software_application))

    # Second pass (hierarchies)
    for pid_row, create_action, software_application in pairs:
        if not pandas_isna(pid_row.parent):
            for parent_pid_tuple in mpr.pids[
                mpr.pids["PID"] == pid_row.PPID
            ].iterrows():
                parent_pid_row = parent_pid_tuple[1]
                parent_prefix = (
                    "#"
                    + urllib.parse.quote(mpr.sampling_session_id)
                    + "_"
                    + urllib.parse.quote(pid_row.parent)
                )
                node_prefix = (
                    "#"
                    + urllib.parse.quote(mpr.sampling_session_id)
                    + "_"
                    + urllib.parse.quote(pid_row.node)
                )

                organize_action_parent_id = (
                    parent_prefix + "_OrganizeAction_workflow_engine_run"
                )
                workflow_parent_id = parent_prefix + "_ComputationalWorkflow"

                cw = wrroc.dereference(workflow_parent_id)
                organize_action = wrroc.dereference(organize_action_parent_id)
                if cw is None:
                    workflow_create_action_parent_id = (
                        parent_prefix + "_CreateAction_workflow_run"
                    )
                    sa_parent_id = parent_prefix + "_SoftwareApplication"

                    the_types = [
                        "ComputationalWorkflow",
                        "HowTo",
                    ]
                    if pandas_isna(parent_pid_row.parent):
                        the_types.append("File")
                        the_types.append("SoftwareSourceCode")

                    cw = wrroc.add(
                        rocrate.model.contextentity.ContextEntity(
                            wrroc,
                            workflow_parent_id,
                            properties={
                                "@type": the_types,
                                "name": parent_pid_row.full_command[0],
                                "description": " ".join(parent_pid_row.full_command),
                            },
                        )
                    )

                    # Register at mainEntity
                    if pandas_isna(parent_pid_row.parent):
                        wrroc.root_dataset.append_to("mainEntity", cw, compact=True)
                        unknown_computer_language_id = "#unknown_computer_language"
                        unknown_computer_language = wrroc.dereference(
                            unknown_computer_language_id
                        )
                        if unknown_computer_language is None:
                            unknown_computer_language = wrroc.add(
                                rocrate.model.contextentity.ContextEntity(
                                    wrroc,
                                    unknown_computer_language_id,
                                    properties={
                                        "@type": "ComputerLanguage",
                                        "name": "Unknown Code",
                                        "description": "Either binary instruction set architecture executed directly by the processor, or byte code or source code executed by an interpreter",
                                    },
                                )
                            )
                        cw.append_to(
                            "programmingLanguage",
                            unknown_computer_language,
                            compact=True,
                        )

                    parent_start_action = (
                        datetime.datetime.fromtimestamp(parent_pid_row.create_time)
                        .astimezone()
                        .isoformat()
                    )
                    action = wrroc.add(
                        rocrate.model.contextentity.ContextEntity(
                            wrroc,
                            workflow_create_action_parent_id,
                            properties={
                                "@type": "CreateAction",
                                "name": f'"Workflow" {parent_pid_row.PID} in sampling session {mpr.sampling_session_id}',
                                "description": " ".join(parent_pid_row.full_command),
                                "startTime": parent_start_action,
                                # "endTime": "",
                            },
                        )
                    )

                    organize_action = wrroc.add(
                        rocrate.model.contextentity.ContextEntity(
                            wrroc,
                            organize_action_parent_id,
                            properties={
                                "@type": "OrganizeAction",
                                "name": f'Run of "workflow" {parent_pid_row.PID}',
                                "startTime": parent_start_action,
                            },
                        )
                    )

                    organize_action.append_to("result", action, compact=True)

                    parent_software_application = wrroc.dereference(sa_parent_id)
                    if parent_software_application is None:
                        assert len(parent_pid_row.full_command) > 0
                        parent_software_application = wrroc.add(
                            rocrate.model.contextentity.ContextEntity(
                                wrroc,
                                sa_parent_id,
                                properties={
                                    "@type": "SoftwareApplication",
                                    "name": parent_pid_row.full_command[0],
                                    "description": " ".join(
                                        parent_pid_row.full_command
                                    ),
                                },
                            )
                        )
                    organize_action.append_to(
                        "instrument", parent_software_application, compact=True
                    )
                    action.append_to("instrument", cw, compact=True)

                assert cw is not None and organize_action is not None

                control_action_id = node_prefix + "_ControlAction"
                control_action = wrroc.add(
                    rocrate.model.contextentity.ContextEntity(
                        wrroc,
                        control_action_id,
                        properties={
                            "@type": "ControlAction",
                            "name": "Orchestrate " + " ".join(pid_row.full_command),
                        },
                    )
                )
                organize_action.append_to("object", control_action, compact=True)

                # Try registering this control action with its parent (if exists)
                control_action.append_to("object", create_action, compact=True)

                howto_step_id = node_prefix + "_HowToStep"
                howto_step = wrroc.add(
                    rocrate.model.contextentity.ContextEntity(
                        wrroc,
                        howto_step_id,
                        properties={
                            "@type": "HowToStep",
                        },
                    )
                )
                howto_step.append_to("workExample", software_application, compact=True)
                cw.append_to("step", howto_step, compact=True)
                cw.append_to("hasPart", software_application, compact=True)
                control_action.append_to("instrument", howto_step, compact=True)


def bundle_as_wrroc(
    series_datasets: "Sequence[pathlib.Path]",
    wrroc_path: "pathlib.Path",
    save_as_directory: "bool" = False,
    default_sampling_session_id: "Optional[str]" = None,
    datapackage_licenses: "Sequence[Mapping[str, Any]]" = DEFAULT_DATAPACKAGE_LICENSES,
) -> "pathlib.Path":
    """
    This method takes as input one directory full of gathered metrics
    about a process tree, and it generates a WRROC describing it properly.
    """

    # Next calls are setting up the pre-requisites for a WRROC
    wrroc = rocrate.rocrate.ROCrate(version="1.1")
    wrroc.metadata.extra_contexts.append(WRROC_CONTEXT)
    # wrroc.metadata.extra_contexts.append("https://www.w3.org/ns/csvw.jsonld")

    # And the term needed by this WRROC metrics generator
    wrroc.metadata.extra_terms.update(
        {
            # See https://schema.org/InstantaneousEvent
            "InstantaneousEvent": SCHEMA_ORG_NAMESPACE + "InstantaneousEvent",
            "csvw": "http://www.w3.org/ns/csvw#",
        }
    )

    wrroc_profiles = [
        rocrate.model.creativework.CreativeWork(
            wrroc,
            identifier="https://w3id.org/ro/wfrun/process/0.5",
            properties={"name": "Process Run Crate", "version": "0.5"},
        ),
        rocrate.model.creativework.CreativeWork(
            wrroc,
            identifier="https://w3id.org/ro/wfrun/workflow/0.5",
            properties={"name": "Workflow Run Crate", "version": "0.5"},
        ),
        rocrate.model.creativework.CreativeWork(
            wrroc,
            identifier="https://w3id.org/ro/wfrun/provenance/0.5",
            properties={"name": "Provenance Run Crate", "version": "0.5"},
        ),
    ]

    wrroc.add(*wrroc_profiles)
    wrroc.root_dataset.append_to("conformsTo", wrroc_profiles, compact=True)

    # Now, the license(s)
    for datapackage_license in datapackage_licenses:
        the_license = wrroc.add(
            rocrate.model.creativework.CreativeWork(
                wrroc,
                identifier=datapackage_license["path"],
                properties={
                    "name": datapackage_license["name"],
                    "description": datapackage_license["title"],
                },
            )
        )

        wrroc.root_dataset.append_to("license", the_license, compact=True)

    wc_profile = rocrate.model.creativework.CreativeWork(
        wrroc,
        identifier="https://w3id.org/workflowhub/workflow-ro-crate/1.0",
        properties={"name": "Workflow RO-Crate", "version": "1.0"},
    )
    wrroc.add(wc_profile)
    wrroc.root_dataset.append_to("conformsTo", wc_profile, compact=True)
    wrroc.metadata.append_to("conformsTo", wc_profile, compact=True)

    # Now, it is time to populate the WRROC
    # TODO: group by sampling session in the future, for the case of distributed sampling sessions
    sampling_session_ids: "Set[str]" = set()
    for series_dataset in series_datasets:
        mpr = metrics_parser(
            series_dataset,
            default_sampling_session_id=default_sampling_session_id,
        )

        describe_metrics_in_wrroc(
            wrroc,
            mpr,
        )

        sampling_session_ids.add(mpr.sampling_session_id)

    sampling_session_ids_str = ", ".join(sampling_session_ids)
    wrroc.root_dataset.append_to(
        "description",
        f"This WRROC was generated by treecript.rocrate {treecript_version} from {len(sampling_session_ids)} sampling sessions: {sampling_session_ids_str}",
        compact=True,
    )
    wrroc.root_dataset.append_to(
        "name", f"treecript generated WRROC of {sampling_session_ids_str}", compact=True
    )

    # Last, save it!
    if save_as_directory:
        wrroc.write(wrroc_path)
    else:
        wrroc.write_zip(wrroc_path)

    return wrroc_path


def main() -> "None":
    parser = argparse.ArgumentParser()

    meg = parser.add_mutually_exclusive_group()
    meg.add_argument(
        "-q",
        dest="logging_level",
        const=logging.ERROR,
        help="Be quiet, print only errors",
        action="store_const",
    )
    meg.add_argument(
        "-d",
        dest="logging_level",
        const=logging.DEBUG,
        help="Print debug messages",
        action="store_const",
    )

    parser.add_argument(
        "--as-directory",
        dest="as_directory",
        default=False,
        help="Store the RO-Crate as a directory instead of a zip archive",
        action="store_true",
    )

    parser.add_argument(
        "--default-sampling-session-id",
        dest="default_sampling_session_id",
        type=str,
        help="In case some of the series directories do not have an assigned sampling session id, assign by default this one",
    )

    parser.add_argument(
        "rocrate_dest",
        help="Path to the RO-Crate",
        type=pathlib.Path,
    )
    parser.add_argument(
        "series_datasets",
        nargs="+",
        help="Series datasets (both directories and zip archives are valid frictionless data packages) to be described within the WRROC",
        type=pathlib.Path,
    )

    args = parser.parse_args()

    logging_level = (
        args.logging_level if args.logging_level is not None else logging.WARNING
    )

    logging.basicConfig(level=logging_level)

    do_exit = False
    for series_dataset in args.series_datasets:
        if series_dataset.is_file():
            logger.error(
                f"Sorry, file {series_dataset.as_posix()} cannot be processed because this tool is not ready to work with archived series datasets yet"
            )
            do_exit = True

    if do_exit:
        sys.exit(1)

    bundle_as_wrroc(
        args.series_datasets,
        args.rocrate_dest,
        save_as_directory=args.as_directory,
        default_sampling_session_id=args.default_sampling_session_id,
    )


if __name__ == "__main__":
    main()
