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

import argparse
import atexit
import copy
import datetime
import hashlib
import json
import logging
import os
import pathlib
import psutil
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import types
import uuid
import zipfile

from typing import (
    cast,
    TYPE_CHECKING,
)

if TYPE_CHECKING:
    from typing import (
        Any,
        Mapping,
        MutableMapping,
        MutableSequence,
        Optional,
        Sequence,
        Set,
        Tuple,
        TypedDict,
    )

    class FrictionlessResource(TypedDict, total=False):
        name: str
        path: str
        description: str
        mediatype: str
        bytes: int
        format: str
        schema: str
        hash: str


from .common import (
    AGGREGATION_METRICS_FILENAME,
    AGGREGATION_METRICS_SCHEMA,
    AGGREGATION_METRICS_SCHEMA_FILENAME,
    COMMAND_JSON_FILENAME_TEMPLATE,
    COMMAND_TXT_FILENAME_TEMPLATE,
    CPU_DETAILS_FILENAME,
    CORE_AFFINITY_FILENAME,
    DATAPACKAGE_FILE2SCHEMA,
    DATAPACKAGE_FILENAME,
    DEFAULT_DATAPACKAGE_LICENSES,
    METRICS_CSV_FILENAME_TEMPLATE,
    METRICS_SCHEMA,
    METRICS_SCHEMA_FILENAME,
    PARENT_SAMPLING_SESSION_FILENAME,
    PIDS_FILENAME,
    PIDS_SCHEMA,
    PIDS_SCHEMA_FILENAME,
    REFERENCE_PID_FILENAME,
    SAMPLING_PERIOD_FILENAME,
    SAMPLING_SESSION_FILENAME,
    parse_cpuinfo,
)

# Module level logger
logger = logging.getLogger(__name__)


def analyse_list_of_processes(
    children: "Sequence[psutil.Process]",
    processor2corecpu: "Mapping[str, Tuple[str, str]]",
    recorded_pids: "MutableMapping[int, psutil.Process]",
    children_dicts: "MutableSequence[Tuple[Mapping[str, Any], str]]",
    container_data: "Sequence[Tuple[str, float, str, int]]" = (),
    docker_following_pids: "Mapping[int, int]" = types.MappingProxyType({}),
) -> "Sequence[Tuple[int, int]]":
    new_pid_pairs: "MutableSequence[Tuple[int, int]]" = []

    container_data_rw = cast(
        "MutableSequence[Tuple[str, float, str, int]]", copy.copy(container_data)
    )

    for child in children:
        child_pid_int = child.pid
        if (child_pid_int in recorded_pids) and recorded_pids[
            child_pid_int
        ].create_time() == child.create_time():
            mode_w = "a"
            # This is needed for accurate CPU percentages
            child = recorded_pids[child_pid_int]
        else:
            mode_w = "w"
            recorded_pids[child_pid_int] = child

        try:
            with child.oneshot():
                # Skip zombie processes
                if child.is_running() and child.status() != psutil.STATUS_ZOMBIE:
                    child_threads = child.threads()
                    child_d = child.as_dict(
                        attrs=[
                            "name",
                            "cmdline",
                            "cpu_times",
                            "memory_info",
                            "memory_full_info",
                            "io_counters",
                            "net_connections",
                            "pid",
                            "cpu_percent",
                            "memory_percent",
                            "num_threads",
                            "cpu_num",
                            "create_time",
                            "status",
                            "ppid",
                        ],
                    )

                    # The process suddenly disappeared
                    if (
                        child_d["cpu_times"] is not None
                        and child_d["cmdline"] is not None
                        and child_d["memory_info"] is not None
                    ):
                        threads_processor_num: "Set[int]" = set()
                        threads_core_num: "Set[str]" = set()
                        threads_cpu_num: "Set[str]" = set()
                        for thr in child_threads:
                            processor_id: "int" = child_d["cpu_num"]
                            if thr.id > 0 and thr.id != child_d["pid"]:
                                try:
                                    processor_id = psutil.Process(thr.id).cpu_num()
                                except psutil.NoSuchProcess:
                                    # For transient cases
                                    pass
                            threads_processor_num.add(processor_id)
                            processor_id_str = str(processor_id)

                            unambiguous_core_id = processor2corecpu[processor_id_str]
                            threads_core_num.add(unambiguous_core_id[1])
                            threads_cpu_num.add(unambiguous_core_id[0])

                        child_d["threads_processor_num"] = threads_processor_num
                        child_d["threads_core_num"] = threads_core_num
                        child_d["threads_cpu_num"] = threads_cpu_num

                        # First attempt: already recorded
                        if len(docker_following_pids) > 0:
                            new_ppid = docker_following_pids.get(child_pid_int)
                            # Patching the reference to the parent
                            if new_ppid is not None:
                                # logger.error(
                                #    f"switched {child_pid_int} parent: {child_d['ppid']} => {new_ppid}"
                                # )
                                child_d["ppid"] = new_ppid

                        # Are there docker instances involved?
                        if (
                            len(container_data_rw) > 0
                            and child_d["name"] == "docker"
                            and child_d["cmdline"][1] == "run"
                        ):
                            # logger.error(f"Candidate docker {child_pid_int}")
                            # Matching
                            i_c_t_t: "Optional[int]"
                            for i_c_t_t, c_t_t in enumerate(container_data_rw):
                                (
                                    container_id,
                                    container_creation,
                                    container_image,
                                    container_pid,
                                ) = c_t_t
                                if (
                                    container_creation > child_d["create_time"]
                                    and container_image in child_d["cmdline"]
                                ):
                                    new_pid_pairs.append((container_pid, child_pid_int))
                                    # logger.error(
                                    #    f"Matched docker {child_pid_int} => child {container_pid}"
                                    # )
                                    break
                            else:
                                i_c_t_t = None

                            if i_c_t_t is not None:
                                del container_data_rw[i_c_t_t]

                        children_dicts.append((child_d, mode_w))
                elif mode_w == "w" and child_pid_int in recorded_pids:
                    # Keeping the internal structures tidied up
                    del recorded_pids[child_pid_int]
        except psutil.NoSuchProcess:
            # Keeping the internal structures tidied up
            if mode_w == "w" and child_pid_int in recorded_pids:
                del recorded_pids[child_pid_int]
        except Exception:
            logger.exception("FIXME: Unexpected exception, please report developers")

    return new_pid_pairs


def execution_metrics_collector(
    cmdline: "Sequence[str]",
    reldatadir: "pathlib.Path",
    sleep_secs: "float" = 1,
    timestamp_format: "str" = "%Y-%m-%d %H:%M:%S%z",
    match_docker: "bool" = False,
    sampling_session_id: "Optional[str]" = None,
    parent_sampling_session_id: "Optional[str]" = None,
    overriden_sampling_rel_dir: "Optional[str]" = None,
    remove_sampling_dir: "bool" = False,
    generate_sampling_archive: "bool" = False,
    remove_previous_sampling: "bool" = False,
) -> "Tuple[pathlib.Path, int]":
    # See https://stackoverflow.com/a/4791612

    # We need to have a working sampling_session_id, in order to propagate
    # it to the child process
    if sampling_session_id is None:
        sampling_session_id = str(uuid.uuid4())

    the_env: "MutableMapping[str, str]" = dict(os.environ)
    the_env["TREECRIPT_PARENT_SESSION_ID"] = sampling_session_id
    # When execution-metrics-collector is run from a generated pyinstaller
    # there can be problems related to libraries
    if "_PYI_ARCHIVE_FILE" in the_env:
        if "LD_LIBRARY_PATH_ORIG" in the_env:
            the_env["LD_LIBRARY_PATH"] = the_env.pop("LD_LIBRARY_PATH_ORIG")
        elif "LD_LIBRARY_PATH" in the_env:
            del the_env["LD_LIBRARY_PATH"]
        for env_name in (
            "_PYI_ARCHIVE_FILE",
            "_PYI_PARENT_PROCESS_LEVEL",
            "_PYI_LINUX_PROCESS_NAME",
            "_PYI_APPLICATION_HOME_DIR",
        ):
            if env_name in the_env:
                del the_env[env_name]

    pop = subprocess.Popen(cmdline, preexec_fn=os.setsid, env=the_env)  # noqa: PLW1509
    # Just to be sure every descendant disappears
    atexit.register(
        os.killpg, os.getpgid(pop.pid), getattr(signal, "SIGKILL", signal.SIGTERM)
    )
    metrics_path = process_metrics_collector(
        pop.pid,
        reldatadir,
        sleep_secs=sleep_secs,
        timestamp_format=timestamp_format,
        match_docker=match_docker,
        sampling_session_id=sampling_session_id,
        parent_sampling_session_id=parent_sampling_session_id,
        overriden_sampling_rel_dir=overriden_sampling_rel_dir,
        remove_sampling_dir=remove_sampling_dir,
        generate_sampling_archive=generate_sampling_archive,
        remove_previous_sampling=remove_previous_sampling,
    )
    # Just for completeness
    exit_val = pop.wait()
    # This is needed to avoid an exception on properly finished executions
    atexit.unregister(os.killpg)

    return metrics_path, exit_val


def process_metrics_collector(
    pid: "int",
    reldatadir: "pathlib.Path",
    sleep_secs: "float" = 1,
    timestamp_format: "str" = "%Y-%m-%d %H:%M:%S%z",
    match_docker: "bool" = False,
    sampling_session_id: "Optional[str]" = None,
    parent_sampling_session_id: "Optional[str]" = None,
    datapackage_licenses: "Sequence[Mapping[str, Any]]" = DEFAULT_DATAPACKAGE_LICENSES,
    overriden_sampling_rel_dir: "Optional[str]" = None,
    remove_sampling_dir: "bool" = False,
    generate_sampling_archive: "bool" = False,
    remove_previous_sampling: "bool" = False,
) -> "pathlib.Path":
    # If the process does not exist, it will raise a psutil.NoSuchProcess exception
    try:
        p = psutil.Process(pid)
    except psutil.NoSuchProcess:
        logger.error(f"ERROR: Process ID {pid} not found.")
        raise

    if remove_sampling_dir and not generate_sampling_archive:
        logger.warning(
            "Requested removing sampling session dir and not generating zip. Discarding."
        )
        remove_sampling_dir = False

    current_time = datetime.datetime.now().astimezone()
    if overriden_sampling_rel_dir is not None:
        dir_name = reldatadir / overriden_sampling_rel_dir
    else:
        dir_name = reldatadir / f"{current_time.strftime('%Y_%m_%d-%H_%M')}-{pid}"

    if dir_name.is_dir() or dir_name.exists():
        if remove_previous_sampling:
            if dir_name.is_dir(follow_symlinks=False):
                shutil.rmtree(dir_name)
            else:
                dir_name.unlink()
        else:
            errmsg = f"Sampling directory {dir_name.as_posix()} already exists, and it was not allowed to remove it"
            logger.error(errmsg)
            raise FileExistsError(errmsg)
    dir_name.mkdir(parents=True, exist_ok=True)

    archive_name: "Optional[pathlib.Path]" = None
    if generate_sampling_archive:
        archive_name = dir_name.parent / (dir_name.name + ".zip")
        if archive_name.is_file() or archive_name.exists():
            if remove_previous_sampling:
                if archive_name.is_dir(follow_symlinks=False):
                    shutil.rmtree(archive_name)
                else:
                    archive_name.unlink()
            else:
                errmsg = f"Sampling archive {archive_name.as_posix()} already exists, and it was not allowed to remove it"
                logger.error(errmsg)
                raise FileExistsError(errmsg)

    if sampling_session_id is None:
        sampling_session_id = str(uuid.uuid4())
    sampling_session_filename = dir_name / SAMPLING_SESSION_FILENAME
    with sampling_session_filename.open(mode="w", encoding="utf-8") as ssF:
        ssF.write(sampling_session_id)

    if parent_sampling_session_id is not None:
        parent_sampling_session_filename = dir_name / PARENT_SAMPLING_SESSION_FILENAME
        with parent_sampling_session_filename.open(mode="w", encoding="utf-8") as pssF:
            pssF.write(parent_sampling_session_id)

    cpu_hash, processor2corecpu = parse_cpuinfo()

    cpu_details_filename = dir_name / CPU_DETAILS_FILENAME
    with cpu_details_filename.open(mode="w", encoding="utf-8") as cdF:
        json.dump(list(cpu_hash.values()), cdF, indent=4)

    processor_topology = [
        {
            "processor_id": processor_id,
            "cpu_id": physid_core[0],
            "core_id": physid_core[1],
        }
        for processor_id, physid_core in processor2corecpu.items()
    ]

    core_affinity_filename = dir_name / CORE_AFFINITY_FILENAME
    with core_affinity_filename.open(mode="w", encoding="utf-8") as caF:
        json.dump(processor_topology, caF, indent=4)

    reference_pid_filename = dir_name / REFERENCE_PID_FILENAME
    with reference_pid_filename.open(mode="w", encoding="utf-8") as cF:
        cF.write(str(pid))

    sampling_period_filename = dir_name / SAMPLING_PERIOD_FILENAME
    with sampling_period_filename.open(mode="w", encoding="utf-8") as sF:
        sF.write(str(sleep_secs))

    metrics_schema_filename = dir_name / METRICS_SCHEMA_FILENAME
    with metrics_schema_filename.open(mode="w", encoding="utf-8") as msF:
        json.dump(METRICS_SCHEMA, msF, indent=4, sort_keys=True)

    metrics_cols = list(map(lambda f: f["name"], METRICS_SCHEMA["fields"]))

    pids_schema_filename = dir_name / PIDS_SCHEMA_FILENAME
    with pids_schema_filename.open(mode="w", encoding="utf-8") as psF:
        json.dump(PIDS_SCHEMA, psF, indent=4, sort_keys=True)

    pids_filename = dir_name / PIDS_FILENAME

    pids_cols = list(map(lambda f: f["name"], PIDS_SCHEMA["fields"]))

    with pids_filename.open(mode="w", encoding="utf-8") as cH:
        print("\t".join(pids_cols), file=cH)

    aggregation_metrics_schema_filename = dir_name / AGGREGATION_METRICS_SCHEMA_FILENAME
    with aggregation_metrics_schema_filename.open(mode="w", encoding="utf-8") as amsF:
        json.dump(AGGREGATION_METRICS_SCHEMA, amsF, indent=4, sort_keys=True)

    agg_metrics = dir_name / AGGREGATION_METRICS_FILENAME

    agg_metrics_cols = list(
        map(lambda f: f["name"], AGGREGATION_METRICS_SCHEMA["fields"])
    )

    with agg_metrics.open(mode="w", encoding="utf-8") as cH:
        print("\t".join(agg_metrics_cols), file=cH)

    # Frictionless datapackage (in continuous change)
    datapackage_filename = dir_name / DATAPACKAGE_FILENAME

    resources: "MutableSequence[FrictionlessResource]" = [
        {
            "name": REFERENCE_PID_FILENAME,
            "path": REFERENCE_PID_FILENAME,
            "description": "PID of the root process being monitored",
            "mediatype": "text/plain",
            "bytes": reference_pid_filename.stat().st_size,
        },
        {
            "name": SAMPLING_PERIOD_FILENAME,
            "path": SAMPLING_PERIOD_FILENAME,
            "description": "Sampling rate in seconds (usually 1)",
            "mediatype": "text/plain",
            "bytes": sampling_period_filename.stat().st_size,
        },
        {
            "name": SAMPLING_SESSION_FILENAME,
            "path": SAMPLING_SESSION_FILENAME,
            "description": "A unique id of the sampling session (for future integration of distributed metrics)",
            "mediatype": "text/plain",
            "bytes": sampling_session_filename.stat().st_size,
        },
        {
            "name": PIDS_FILENAME,
            "path": PIDS_FILENAME,
            "description": "Table of all spawned processes with timestamps and parent PIDs",
            "format": "csv",
            "mediatype": "text/csv",
            "schema": PIDS_SCHEMA_FILENAME,
        },
        {
            "name": AGGREGATION_METRICS_FILENAME,
            "path": AGGREGATION_METRICS_FILENAME,
            "description": "Time series of aggregated metrics across all processes",
            "format": "csv",
            "mediatype": "text/csv",
            "schema": AGGREGATION_METRICS_SCHEMA_FILENAME,
        },
        {
            "name": CPU_DETAILS_FILENAME,
            "path": CPU_DETAILS_FILENAME,
            "description": "Physical CPU information from `/proc/cpuinfo`",
            "mediatype": "application/json",
            "bytes": cpu_details_filename.stat().st_size,
        },
        {
            "name": CORE_AFFINITY_FILENAME,
            "path": CORE_AFFINITY_FILENAME,
            "description": "Processor-to-core-to-CPU mapping derived from `/proc/cpuinfo`",
            "mediatype": "application/json",
            "bytes": core_affinity_filename.stat().st_size,
        },
    ]

    if parent_sampling_session_id is not None:
        resources.append(
            {
                "name": PARENT_SAMPLING_SESSION_FILENAME,
                "path": PARENT_SAMPLING_SESSION_FILENAME,
                "description": "The unique id of a parent sampling session related to this (for future integration of distributed metrics)",
                "mediatype": "text/plain",
                "bytes": parent_sampling_session_filename.stat().st_size,
            }
        )

    datapackage = {
        "$schema": DATAPACKAGE_FILE2SCHEMA[DATAPACKAGE_FILENAME].id,
        "id": sampling_session_id,
        "name": f"treecript_{sampling_session_id}",
        "title": f"Sampling session {sampling_session_id} performed by treecript",
        "licenses": datapackage_licenses,
        "resources": resources,
        "created": current_time.isoformat(),
    }

    # This operation has to be performed each time a new resource is appended
    with datapackage_filename.open(mode="w", encoding="utf-8") as dpf:
        json.dump(datapackage, dpf, indent=4, sort_keys=True)

    docker_cli = None
    docker_errors_NotFound = BaseException
    if match_docker:
        try:
            import docker
            import docker.errors

            try:
                docker_cli = docker.from_env()

            except docker.errors.DockerException:
                logger.info(
                    "Docker service not reachable. Processes spawned using docker will not be properly tracked"
                )
            finally:
                docker_errors_NotFound = docker.errors.NotFound  # type: ignore[assignment]
        except ModuleNotFoundError:
            logger.info(
                "Docker python feature not installed. Processes spawned using docker will not be properly tracked"
            )

    recorded_pids: "MutableMapping[int, psutil.Process]" = dict()

    # From docker cli to child process
    docker_followed_pids: "MutableMapping[int, int]" = dict()
    # From child process to docker cli
    docker_following_pids: "MutableMapping[int, int]" = dict()

    docker_avoided_pids: "Set[int]" = set()

    while p.is_running() and p.status() != psutil.STATUS_ZOMBIE:
        container_data = []

        possible_docker_pids = set()
        if docker_cli is not None:
            tries = 5
            while tries > 0:
                try:
                    containers = docker_cli.containers.list()

                    docker_prev_pids = set(docker_following_pids.keys())
                    docker_prev_notpids = set(docker_avoided_pids)
                    for container in containers:
                        # Skip unidentified container instances
                        if container.id is None:
                            continue
                        container_pid: "Optional[int]" = container.attrs.get(
                            "State", {}
                        ).get("Pid")
                        if container_pid is not None:
                            if container_pid in docker_prev_pids:
                                docker_prev_pids.remove(container_pid)
                            elif container_pid in docker_prev_notpids:
                                docker_prev_notpids.remove(container_pid)
                            else:
                                possible_docker_pids.add(container_pid)
                                container_created = container.attrs["Created"]
                                if sys.version_info < (3, 11):
                                    matched = re.search(
                                        r"\:(\d\d)(?:\.\d+)?Z$", container_created
                                    )
                                    if matched is not None:
                                        container_created = (
                                            container_created[0 : matched.span()[0]]
                                            + ":"
                                            + matched.group(1)
                                            + "+00:00"
                                        )
                                container_image: "Optional[str]" = container.attrs[
                                    "Config"
                                ].get("Image")
                                if container_image is not None:
                                    container_data.append(
                                        (
                                            container.id,
                                            datetime.datetime.fromisoformat(
                                                container_created
                                            ).timestamp(),
                                            container_image,
                                            container_pid,
                                        )
                                    )

                    # Keeping the internal lists clean
                    if len(docker_prev_notpids) > 0:
                        docker_avoided_pids -= docker_prev_notpids

                    # Keeping the internal lists clean
                    if len(docker_prev_pids) > 0:
                        for prev_pid in docker_prev_pids:
                            parent_pid = docker_following_pids.pop(prev_pid)
                            if parent_pid in docker_followed_pids:
                                del docker_followed_pids[parent_pid]

                    # Sorting in place by date
                    if len(container_data) > 1:
                        container_data.sort(key=lambda c: c[1])

                    break
                except BaseException as be:
                    if docker_errors_NotFound != BaseException and isinstance(
                        be, docker_errors_NotFound
                    ):
                        tries -= 1
                        if tries == 0:
                            logger.warning(
                                "Failed getting the list of docker instances after 5 tries"
                            )
                            break
                    else:
                        logger.warning("Failed to get the list of docker instances")
                        break

        timestamp_str = datetime.datetime.now().astimezone().strftime(timestamp_format)

        children_dicts: "MutableSequence[Tuple[Mapping[str, Any], str]]" = []
        children = p.children(recursive=True)
        children.insert(0, p)

        # First pass, gather all
        new_pid_pairs = analyse_list_of_processes(
            children,
            processor2corecpu,
            recorded_pids,
            children_dicts,
            container_data=container_data,
            docker_following_pids=docker_following_pids,
        )

        for child_pid, parent_pid in new_pid_pairs:
            possible_docker_pids.remove(child_pid)
            docker_followed_pids[parent_pid] = child_pid
            docker_following_pids[child_pid] = parent_pid

        if len(docker_following_pids) > 0:
            docker_following_pids_instances = []
            for the_pid in docker_following_pids:
                try:
                    the_pid_instance = (
                        recorded_pids[the_pid]
                        if the_pid in recorded_pids
                        else psutil.Process(the_pid)
                    )
                    docker_following_pids_instances.append(the_pid_instance)
                    docker_following_pids_instances.extend(
                        the_pid_instance.children(recursive=True)
                    )
                except psutil.NoSuchProcess:
                    logger.error(f"ERROR: Process ID {the_pid} from docker not found.")

            if len(docker_following_pids_instances) > 0:
                children.extend(docker_following_pids_instances)
                analyse_list_of_processes(
                    docker_following_pids_instances,
                    processor2corecpu,
                    recorded_pids,
                    children_dicts,
                    docker_following_pids=docker_following_pids,
                )

        # Does any docker unmatched pid remain?
        if len(possible_docker_pids) > 0:
            docker_avoided_pids.update(possible_docker_pids)

        children_dicts_dict = {
            child_d["pid"]: child_d for (child_d, mode_w) in children_dicts
        }

        # Second pass, print all
        unique_processors = set()
        unique_cores = set()
        unique_cpus = set()
        sumuss = 0
        sumswap = 0
        sumthreads = 0
        sum_read_count = 0
        sum_write_count = 0
        sum_read_bytes = 0
        sum_write_bytes = 0
        sum_read_chars = 0
        sum_write_chars = 0
        for child_d, mode_w in children_dicts:
            child_pid = child_d["pid"]
            child_pid_str = str(child_pid)
            create_time = child_d["create_time"]
            csv_filename = dir_name / METRICS_CSV_FILENAME_TEMPLATE.format(
                child_pid_str, create_time
            )

            c_cpu = child_d["cpu_times"]
            c_full_mem = child_d["memory_full_info"]
            c_mem = child_d["memory_info"]
            if c_full_mem is None:
                c_full_mem = c_mem
            else:
                c_mem = c_full_mem
            c_io = child_d["io_counters"]
            c_conn = child_d["net_connections"]
            # The process suddenly disappeared
            if c_cpu is None or c_full_mem is None or child_d["cmdline"] is None:
                continue

            if mode_w == "w":
                logger.info(f"Writing data to CSV file {csv_filename.as_posix()}...")

                command_filename = dir_name / COMMAND_TXT_FILENAME_TEMPLATE.format(
                    child_pid_str, create_time
                )
                command_json = dir_name / COMMAND_JSON_FILENAME_TEMPLATE.format(
                    child_pid_str, create_time
                )

                with command_filename.open(mode="w", encoding="utf-8") as cF:
                    print(" ".join(child_d["cmdline"]), file=cF)
                # Maybe include more static process metadata in the future
                with command_json.open(mode="w", encoding="utf-8") as cJ:
                    json.dump(child_d["cmdline"], cJ)

                parent_pid_str: "str" = str(child_d["ppid"])
                parent_create_time = children_dicts_dict.get(child_d["ppid"], {}).get(
                    "create_time"
                )
                if parent_create_time is not None:
                    # parent_creation_timestamp = datetime.datetime.fromtimestamp(
                    #    parent_create_time
                    # ).strftime(timestamp_format)
                    parent_creation_timestamp = str(parent_create_time)
                else:
                    # logger.error(f"{child_pid} {parent_pid_str}")
                    parent_pid_str = "-"
                    parent_creation_timestamp = "-"

                with pids_filename.open(mode="a", encoding="utf-8") as cH:
                    creation_timestamp = datetime.datetime.fromtimestamp(
                        create_time
                    ).strftime(timestamp_format)
                    print(
                        "\t".join(
                            (
                                creation_timestamp,
                                child_pid_str,
                                str(create_time),
                                parent_pid_str,
                                parent_creation_timestamp,
                            )
                        ),
                        file=cH,
                    )

                # This operation has to be performed each time a new resource is appended
                resources.extend(
                    [
                        {
                            "name": command_filename.name,
                            "path": command_filename.name,
                            "description": "Linearized command line for each process",
                            "mediatype": "text/plain",
                            "bytes": command_filename.stat().st_size,
                        },
                        {
                            "name": command_json.name,
                            "path": command_json.name,
                            "description": "JSON representation of the command line",
                            "mediatype": "application/json",
                            "bytes": command_json.stat().st_size,
                        },
                        {
                            "name": csv_filename.name,
                            "path": csv_filename.name,
                            "description": "Per-process time series metrics",
                            "format": "csv",
                            "mediatype": "text/csv",
                            "schema": METRICS_SCHEMA_FILENAME,
                        },
                    ]
                )

                with datapackage_filename.open(mode="w", encoding="utf-8") as dpf:
                    json.dump(datapackage, dpf, indent=4, sort_keys=True)

            with csv_filename.open(mode=mode_w, encoding="utf-8") as cH:
                if mode_w == "w":
                    print(",".join(metrics_cols), file=cH)

                # Counting TCP connections
                tcp_connections = 0
                if c_conn is not None:
                    for c_c in c_conn:
                        if (
                            c_c.family == socket.AF_INET
                            and c_c.type == socket.SOCK_STREAM
                        ):
                            tcp_connections += 1

                c_mem_vms = c_mem.vms
                c_mem_rss = c_mem.rss
                c_full_mem_uss = getattr(c_full_mem, "uss", 0)
                c_full_mem_swap = getattr(c_full_mem, "swap", 0)
                c_io_read_count = getattr(c_io, "read_count", 0)
                c_io_write_count = getattr(c_io, "write_count", 0)
                c_io_read_bytes = getattr(c_io, "read_bytes", 0)
                c_io_write_bytes = getattr(c_io, "write_bytes", 0)
                c_io_read_chars = getattr(c_io, "read_chars", 0)
                c_io_write_chars = getattr(c_io, "write_chars", 0)
                metrics = (
                    timestamp_str,
                    child_pid_str,
                    str(c_mem_vms),
                    str(c_mem_rss),
                    str(child_d["cpu_percent"]),
                    str(child_d["memory_percent"]),
                    str(tcp_connections),
                    str(child_d["num_threads"]),
                    str(c_cpu.user),
                    str(c_cpu.system),
                    str(c_cpu.children_user),
                    str(c_cpu.children_system),
                    str(c_cpu.iowait),
                    str(c_full_mem_uss),
                    str(c_full_mem_swap),
                    str(len(child_d["threads_processor_num"])),
                    str(len(child_d["threads_core_num"])),
                    str(len(child_d["threads_cpu_num"])),
                    " ".join(map(str, child_d["threads_processor_num"])),
                    " ".join(map(str, child_d["threads_core_num"])),
                    " ".join(map(str, child_d["threads_cpu_num"])),
                    str(child_d["status"]),
                    str(c_io_read_count),
                    str(c_io_write_count),
                    str(c_io_read_bytes),
                    str(c_io_write_bytes),
                    str(c_io_read_chars),
                    str(c_io_write_chars),
                )

                # Aggregated statistics
                # unique_cpus.add(child_d["cpu_num"])
                unique_processors.update(child_d["threads_processor_num"])
                unique_cores.update(child_d["threads_core_num"])
                unique_cpus.update(child_d["threads_cpu_num"])
                sumuss += c_full_mem_uss
                sumswap += c_full_mem_swap
                sumthreads += child_d["num_threads"]
                sum_read_count += c_io_read_count
                sum_write_count += c_io_write_count
                sum_read_bytes += c_io_read_bytes
                sum_write_bytes += c_io_write_bytes
                sum_read_chars += c_io_read_chars
                sum_write_chars += c_io_write_chars

                print(",".join(metrics), file=cH)

        with agg_metrics.open(mode="a", encoding="utf-8") as cH:
            print(
                "\t".join(
                    (
                        timestamp_str,
                        str(len(children_dicts)),
                        str(sumthreads),
                        str(len(unique_processors)),
                        str(len(unique_cores)),
                        str(len(unique_cpus)),
                        " ".join(unique_cpus),
                        str(sumuss),
                        str(sumswap),
                        str(sum_read_count),
                        str(sum_write_count),
                        str(sum_read_bytes),
                        str(sum_write_bytes),
                        str(sum_read_chars),
                        str(sum_write_chars),
                    )
                ),
                file=cH,
            )

        time.sleep(sleep_secs)

    # Last but one, post-process the list of resources
    updated_datapackage = False
    for resource in resources:
        r_file = dir_name / pathlib.Path(resource["path"])
        if "bytes" not in resource:
            try:
                resource["bytes"] = r_file.stat().st_size
                updated_datapackage = True
            except BaseException:
                logger.warning(
                    f"Unable to stat the file {r_file.as_posix()} in order to compute its digest"
                )
        if "hash" not in resource:
            m = hashlib.sha256()
            try:
                with r_file.open(mode="rb") as rfH:
                    while True:
                        buf = rfH.read(65536)
                        if len(buf) == 0:
                            break
                        m.update(buf)
                resource["hash"] = "sha256:" + m.hexdigest()
                updated_datapackage = True
            except BaseException:
                # In case something happens, next
                logger.warning(
                    f"Unable to re-read the file {r_file.as_posix()} in order to compute its digest"
                )

    if updated_datapackage:
        with datapackage_filename.open(mode="w", encoding="utf-8") as dpf:
            json.dump(datapackage, dpf, indent=4, sort_keys=True)

    generated_archive = False
    ret_name = dir_name
    if dir_name.is_dir() and archive_name is not None:
        try:
            with zipfile.ZipFile(archive_name, mode="x") as zF:
                for member in dir_name.iterdir():
                    zF.write(member, arcname=member.name)
            generated_archive = True
            ret_name = archive_name
        except BaseException:
            logger.exception(
                f"Unable to create archive {archive_name} (see stack trace)"
            )

    if generated_archive and remove_sampling_dir:
        shutil.rmtree(dir_name)

    return ret_name


def get_common_argparser(is_process: "bool") -> "argparse.ArgumentParser":
    par_parser = argparse.ArgumentParser()

    meg = par_parser.add_mutually_exclusive_group()
    meg.add_argument(
        "-q",
        dest="logging_level",
        const=logging.ERROR,
        help="Be quiet, print only the consumption",
        action="store_const",
    )
    meg.add_argument(
        "-d",
        dest="logging_level",
        const=logging.DEBUG,
        help="Switch logging to Be quiet, print only the consumption",
        action="store_const",
    )

    par_parser.add_argument(
        "--session-id",
        dest="sampling_session_id",
        type=str,
        help="Fixed sampling session id (instead a random one or the one provided through environment variable TREECRIPT_SESSION_ID)",
    )

    par_parser.add_argument(
        "--parent-session-id",
        dest="parent_sampling_session_id",
        type=str,
        help="Parent sampling session id (instead no one set or the one provided through environment variable TREECRIPT_PARENT_SESSION_ID)",
    )

    par_parser.add_argument(
        "--sampling-period",
        dest="sleep_secs",
        type=float,
        help="Sampling period, in seconds (defaults 1)",
    )

    par_parser.add_argument(
        "--override-sampling-session-dirname",
        dest="overriden_sampling_rel_dir",
        type=str,
        help="Override autogenerated sampling session relative directory name by this one",
    )

    par_parser.add_argument(
        "--generate-sampling-archive",
        dest="generate_sampling_archive",
        action="store_true",
        default=False,
        help="Generate a sampling Zip archive with the contents of the sampling directory, at the same level of the sampling directory, with the same name plus extension zip",
    )

    par_parser.add_argument(
        "--remove-sampling-dir",
        dest="remove_sampling_dir",
        action="store_true",
        default=False,
        help="Remove sampling directory once finished (to be used in conjunction with --generate-sampling-archive",
    )

    par_parser.add_argument(
        "--overwrite",
        dest="remove_previous_sampling",
        action="store_true",
        default=False,
        help="If the sampling session directory or archive already exist, overwrite them",
    )

    par_parser.add_argument(
        "--skip-matching-docker",
        dest="match_docker",
        action="store_false",
        default=True,
        help="Disable the docker instances matching code (should be enabled for docker instance's subprocesses decection)",
    )

    if is_process:
        par_parser.add_argument(
            "pid",
            type=int,
            help="Process id to be monitored",
        )

    par_parser.add_argument(
        "results_dir",
        help="Parent directory where the session is going to be stored",
        type=pathlib.Path,
    )

    if is_process:
        par_parser.add_argument(
            "sleep_secs",
            nargs="?",
            type=float,
            help="Sampling period, in seconds (defaults 1)",
        )
    else:
        par_parser.add_argument(
            "results_dir",
            help="Parent directory where the session is going to be stored",
            type=pathlib.Path,
        )
        par_parser.add_argument(
            "command_line",
            # Used undocumented argparse.PARSER
            # documented argparse.REMAINDER is like *
            # meanwhile undocumented argparse.PARSER is like +
            # Described at https://bugs.python.org/issue16988
            nargs=argparse.PARSER,
            help="Command line to be run",
        )

    return par_parser


def main() -> "None":
    par_parser = get_common_argparser(is_process=True)

    args = par_parser.parse_args()

    logging_level = (
        args.logging_level if args.logging_level is not None else logging.WARNING
    )

    logging.basicConfig(level=logging_level)

    # Parent sampling session id
    parent_sampling_session_id: "Optional[str]"
    if args.parent_sampling_session_id is not None:
        parent_sampling_session_id = args.parent_sampling_session_id
    else:
        parent_sampling_session_id = os.environ.get("TREECRIPT_PARENT_SESSION_ID")

    # Sampling session id
    sampling_session_id: "Optional[str]"
    if args.sampling_session_id is not None:
        sampling_session_id = args.sampling_session_id
    else:
        sampling_session_id = os.environ.get("TREECRIPT_SESSION_ID")

    if sampling_session_id is None:
        sampling_session_id = str(uuid.uuid4())

    # Sampling period
    if args.sleep_secs is not None:
        sleep_secs = args.sleep_secs
    else:
        sleep_secs_str = os.environ.get("TREECRIPT_SAMPLING_PERIOD", "1")
        sleep_secs = float(sleep_secs_str)

    process_metrics_collector(
        args.pid,
        args.results_dir,
        sleep_secs=sleep_secs,
        match_docker=args.match_docker,
        sampling_session_id=sampling_session_id,
        parent_sampling_session_id=parent_sampling_session_id,
        overriden_sampling_rel_dir=args.overriden_sampling_rel_dir,
        remove_sampling_dir=args.remove_sampling_dir,
        generate_sampling_archive=args.generate_sampling_archive,
        remove_previous_sampling=args.remove_previous_sampling,
    )


def main__commandline() -> "None":
    par_parser = get_common_argparser(is_process=False)

    args = par_parser.parse_args()
    if len(args.command_line) == 0:
        par_parser.print_help()
        sys.exit(1)

    logging_level = (
        args.logging_level if args.logging_level is not None else logging.WARNING
    )

    logging.basicConfig(level=logging_level)

    # Parent sampling session id
    parent_sampling_session_id: "Optional[str]"
    if args.parent_sampling_session_id is not None:
        parent_sampling_session_id = args.parent_sampling_session_id
    else:
        parent_sampling_session_id = os.environ.get("TREECRIPT_PARENT_SESSION_ID")

    # Sampling session id
    sampling_session_id: "Optional[str]"
    if args.sampling_session_id is not None:
        sampling_session_id = args.sampling_session_id
    else:
        sampling_session_id = os.environ.get("TREECRIPT_SESSION_ID")

    if sampling_session_id is None:
        sampling_session_id = str(uuid.uuid4())

    # Sampling period
    if args.sleep_secs is not None:
        sleep_secs = args.sleep_secs
    else:
        sleep_secs_str = os.environ.get("TREECRIPT_SAMPLING_PERIOD", "1")
        sleep_secs = float(sleep_secs_str)

    _, exit_val = execution_metrics_collector(
        args.command_line,
        args.results_dir,
        sleep_secs=sleep_secs,
        match_docker=args.match_docker,
        sampling_session_id=sampling_session_id,
        parent_sampling_session_id=parent_sampling_session_id,
        overriden_sampling_rel_dir=args.overriden_sampling_rel_dir,
        remove_sampling_dir=args.remove_sampling_dir,
        generate_sampling_archive=args.generate_sampling_archive,
        remove_previous_sampling=args.remove_previous_sampling,
    )
    sys.exit(exit_val)
