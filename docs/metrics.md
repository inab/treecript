# Output files and metrics located within a Treecript sampling session directory

[Back to the main README](../README.md) | [Usage](usage.md)

Each `execution-metrics-collector` run creates a subdirectory named after the start timestamp and PID. It contains:

| File                               | Description                                                    |
| ---------------------------------- | -------------------------------------------------------------- |
| `dataset.json`                     | Frictionless datapackage manifest describing the sampling directory |
| `sampling_session.txt`             | A unique id of the sampling session (for future integration of distributed metrics) |
| `parent_sampling_session.txt`      | The unique id of a parent sampling session related to this (for future integration of distributed metrics) |
| `reference_pid.txt`                | PID of the root process being monitored                        |
| `sampling-period-seconds.txt`      | Sampling period in seconds (usually 1)                         |
| `pids.txt`                         | Table of all spawned processes with timestamps and parent PIDs |
| `treecript_pids.tableschema.json`  | Frictionless table schema for `pids.txt` |
| `agg_metrics.tsv`                  | Time series of aggregated metrics across all processes         |
| `treecript_aggregation_metrics.tableschema.json` | Frictionless table schema for `agg_metrics.tsv` |
| `statistics.tsv`                   | Statistics about each one of the processes, like peak memory usage |
| `treecript_statistics.tableschema.json` | Frictionless table schema for `statistics.tsv` |
| `metrics-{pid}_{create_time}.csv`  | Per-process time series metrics                                |
| `treecript_metrics.tableschema.json` | Frictionless table schema for `metrics-{pid}_{create_time}.csv` |
| `command-{pid}_{create_time}.txt`  | Linearized command line for each process                       |
| `command-{pid}_{create_time}.json` | JSON representation of the command line                        |
| `cpu_details.json`                 | Physical CPU information from `/proc/cpuinfo`                  |
| `core_affinity.json`               | Processor-to-core-to-CPU mapping derived from `/proc/cpuinfo`  |

### List of sampled processes (`pids.txt`)

| Column             | Description                                                                            |
| ------------------ | -------------------------------------------------------------------------------------- |
| `Time`             | Timestamp for the first sample gathered for this process                               |
| `PID`              | Process ID                                                                             |
| `create_time`      | The creation timestamp of the process, in UNIX time                                    |
| `PPID`             | Parent process ID within the sampling session                                          |
| `ppid_create_time` | The creation timestamp of the parent process within the sampling session, in UNIX time |

### Per-process time series metrics (`metrics-{pid}_{create_time}.csv`)

| Column            | Description                                                                   |
| ----------------- | ----------------------------------------------------------------------------- |
| `Time`            | Sample timestamp                                                              |
| `PID`             | Process ID                                                                    |
| `Virt`            | Virtual memory size (matches `top` VIRT)                                      |
| `Res`             | Resident set size — non-swapped physical memory (matches `top` RES)           |
| `CPU`             | CPU utilization as a percentage (can exceed 100% for multithreaded processes) |
| `Memory`          | RSS memory as a percentage of total physical system memory                    |
| `TCP connections` | Number of open TCP connections                                                |
| `Thread Count`    | Number of threads (non-cumulative)                                            |
| `User`            | Time spent in user mode (seconds)                                             |
| `System`          | Time spent in kernel mode (seconds)                                           |
| `Children_User`   | User time of child processes (always 0 on Windows/macOS)                      |
| `Children_System` | System time of child processes (always 0 on Windows/macOS)                    |
| `IO`              | Time waiting for blocking I/O (Linux only)                                    |
| `uss`             | Unique Set Size — memory freed if this process terminated now                 |
| `swap`            | Memory swapped out to disk                                                    |
| `processor_num`   | Number of unique CPU processors used                                          |
| `core_num`        | Number of unique CPU cores used                                               |
| `cpu_num`         | Number of unique physical CPUs used                                           |
| `processor_ids`   | IDs of CPU processors used (space-separated)                                  |
| `core_ids`        | IDs of CPU cores used (space-separated)                                       |
| `cpu_ids`         | IDs of physical CPUs used (space-separated)                                   |
| `process_status`  | Process status string (e.g. `sleeping`, `running`)                            |
| `read_count`      | Cumulative number of read syscalls                                            |
| `write_count`     | Cumulative number of write syscalls                                           |
| `read_bytes`      | Bytes physically read from disk (cumulative)                                  |
| `write_bytes`     | Bytes physically written to disk (cumulative)                                 |
| `read_chars`      | Bytes passed to read syscalls (cumulative, Linux only)                        |
| `write_chars`     | Bytes passed to write syscalls (cumulative, Linux only)                       |

### Aggregated metrics (`agg_metrics.tsv`)

Each row is a 1-second sample across all monitored processes combined:

| Column            | Title          | Description                              |
| ----------------- | -------------- | ---------------------------------------- |
| `Time`            | Timestamp      | Sample time                              |
| `numpids`         | Number of PIDs | Processes monitored at that moment       |
| `numthreads`      | Threads        | Total thread count                       |
| `maxprocessors`   | Processors     | Number of distinct CPU processors in use |
| `maxcores`        | Cores          | Number of distinct CPU cores in use      |
| `maxcpus`         | Physical CPUs  | Number of distinct physical CPUs in use  |
| `cpu_ids`         | CPU IDs        | IDs of physical CPUs (space-separated)   |
| `sumuss`          | User memory    | Total user memory across all processes   |
| `sumswap`         | Swap memory    | Total swap memory across all processes   |
| `sum_read_count`  | Read ops       | Total read operations                    |
| `sum_write_count` | Write ops      | Total write operations                   |
| `sum_read_bytes`  | Read bytes     | Bytes physically read                    |
| `sum_write_bytes` | Write bytes    | Bytes physically written                 |
| `sum_read_chars`  | Read chars     | Bytes passed to read syscalls            |
| `sum_write_chars` | Write chars    | Bytes passed to write syscalls           |

### Statistics (`statistics.tsv`, column name compatible with Nextflow)

Each row represents each one of the processes which were monitored. For each process, next metrics, which is a subset compatible with the [Nextflow trace fields](https://docs.seqera.io/nextflow/reference/config/trace#tracefields) are computed from the timeseries:

| Column        | Description                                                                       |
| ------------- | --------------------------------------------------------------------------------- |
| `native_id`   | Process ID                                                                        |
| `name`        | Process name                                                                      |
| `start`       | When the process started (ISO-8601)                                               |
| `complete`    | When the process last sample was gathered (ISO-8601)                              |
| `realtime`    | Time from when the process started to when the last metric was gathered (seconds) |
| `%cpu`        | Mean percentage of CPU                                                            |
| `%mem`        | Mean percentage of memory                                                         |
| `rss`         | Mean RSS memory along the gathered samples (bytes)                                |
| `vmem`        | Mean virtual memory along the gathered samples (bytes)                            |
| `peak_rss`    | Max RSS memory along the gathered samples (bytes)                                 |
| `peak_vmem`   | Max virtual memory along the gathered samples (bytes)                             |
| `rchar`       | Bytes passed to read syscalls (cumulative, Linux only)                            |
| `wchar`       | Bytes passed to write syscalls (cumulative, Linux only)                           |
| `syscr`       | Cumulative number of read syscalls                                                |
| `syscw`       | Cumulative number of write syscalls                                               |
| `read_bytes`  | Bytes physically read from disk (cumulative)                                      |
| `write_bytes` | Bytes physically written to disk (cumulative)                                     |

---
