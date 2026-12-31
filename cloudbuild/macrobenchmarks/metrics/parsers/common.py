"""Cloud Logging helpers shared by macrobenchmark metric parsers."""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass
from typing import Iterable


class MetricEventError(ValueError):
    """A benchmark metric record violates the workload/parser contract."""


@dataclass
class LogEntry:
    timestamp: float  # epoch seconds
    message: str


MAX_PAGE_SIZE = 1000


def _default_read_retry():
    from google.api_core import exceptions as gexc
    from google.api_core import retry as retries

    return retries.Retry(
        predicate=retries.if_exception_type(gexc.ResourceExhausted),
        initial=2.0,
        maximum=60.0,
        multiplier=2.0,
        deadline=180.0,
    )


def _to_log_entry(entry) -> LogEntry:
    payload = entry.text_payload or (
        dict(entry.json_payload) if entry.json_payload else ""
    )
    message = (
        payload
        if isinstance(payload, str)
        else (payload.get("message", "") if payload else "")
    )
    return LogEntry(timestamp=entry.timestamp.timestamp(), message=message)


def iter_log_entries(
    client,
    project: str,
    filter_string: str,
    *,
    page_size: int = MAX_PAGE_SIZE,
    retry=None,
) -> Iterable[LogEntry]:
    if retry is None:
        retry = _default_read_retry()

    def _fetch(token):
        request = {
            "resource_names": [f"projects/{project}"],
            "filter": filter_string,
            "order_by": "timestamp asc",
            "page_size": page_size,
            "page_token": token,
        }
        pager = client.list_log_entries(request=request)
        page = next(pager.pages, None)
        if page is None:
            return None, None
        return page.entries, page.next_page_token

    page_token = None
    while True:
        page, page_token = retry(_fetch)(page_token)
        if page is None:
            return
        for entry in page:
            yield _to_log_entry(entry)
        if not page_token:
            return


def require_finite_nonnegative(raw: str, field_name: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise MetricEventError(
            f"invalid numeric metric field {field_name}: {raw!r}"
        ) from exc
    if not math.isfinite(value) or value < 0:
        raise MetricEventError(
            f"non-finite or negative metric field {field_name}: {raw!r}"
        )
    return value


def build_filter(
    *,
    project: str,
    run_id: str,
    start_time: str,
    end_time: str,
    pod_suffix: str,
    payload_clause: str,
    cluster_name: str | None = None,
    namespace: str | None = None,
) -> str:
    """Build a Cloud Logging filter for one macrobenchmark run's workload pods."""
    extra = ""
    if cluster_name:
        extra += f'resource.labels.cluster_name="{cluster_name}" '
    if namespace:
        extra += f'resource.labels.namespace_name="{namespace}" '
    return (
        'resource.type="k8s_container" '
        f'resource.labels.project_id="{project}" '
        f"{extra}"
        f'resource.labels.pod_name:"{run_id}{pod_suffix}" '
        "severity>=DEFAULT "
        f'timestamp>="{start_time}" '
        f'timestamp<="{end_time}" '
        f"AND ({payload_clause})"
    )


def run_parser_cli(
    *,
    description: str,
    build_filter_fn,
    parse_fn,
    write_fn,
    require_checkpoint_location: bool = True,
    argv=None,
) -> None:
    """Parse standard scraper flags, fetch log entries, parse, and write CSVs."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--start-time", required=True, help="RFC3339")
    parser.add_argument("--end-time", required=True, help="RFC3339")
    # Accepted so scrape_metrics.sh calls every parser the same way.
    parser.add_argument("--checkpoint-location", required=require_checkpoint_location)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--cluster-name")
    parser.add_argument("--namespace")
    args = parser.parse_args(argv)

    from google.cloud.logging_v2.services.logging_service_v2 import (
        LoggingServiceV2Client,
    )

    client = LoggingServiceV2Client()
    filter_string = build_filter_fn(
        project=args.project,
        run_id=args.run_id,
        start_time=args.start_time,
        end_time=args.end_time,
        cluster_name=args.cluster_name,
        namespace=args.namespace,
    )
    parsed = parse_fn(iter_log_entries(client, args.project, filter_string), args)
    write_fn(parsed, args.out_dir)
    print(f"Wrote raw metrics to {args.out_dir}")
