import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import Any

import requests
from lazy import lazy

from src.handlers.base_api import APIEnvConfig, BaseAPI
from src.utils.commons import as_utc, date_windows
from src.utils.log_util import get_logger

log = get_logger(Path(__file__).stem)

GOOGLE_HEALTH_ENV_CONFIG = APIEnvConfig(
    CLIENT_ID='GOOGLE_HEALTH_CLIENT_ID',
    CLIENT_SECRET='GOOGLE_HEALTH_CLIENT_SECRET',
    REFRESH_TOKEN='GOOGLE_HEALTH_REFRESH_TOKEN',
    ACCESS_TOKEN='GOOGLE_HEALTH_ACCESS_TOKEN',
    EXPIRES_AT='GOOGLE_HEALTH_EXPIRES_AT',
)

API_ROOT = 'https://health.googleapis.com/v4'
TOKEN_URI = 'https://oauth2.googleapis.com/token'

# dataSourceFamily is rejected by the API for these data types.
_NO_SOURCE_FAMILY = frozenset({'sleep', 'food', 'food-measurement-unit'})

# The API caps page size at 25 for these session types, 10000 elsewhere.
_SMALL_PAGE_TYPES = frozenset({'exercise', 'sleep'})


class GoogleHealthError(Exception):
    """Base class for every error raised by this module."""


class UnsupportedOperation(GoogleHealthError):
    """Raised when a data type does not support the requested operation."""


@dataclass(frozen=True)
class DataTypeSpec:
    """Static description of one Google Health data type."""

    name: str  # hyphenated id used in URLs, e.g. "active-energy-burned"
    record_type: str  # Interval | Sample | Daily | Session | Food
    operations: frozenset  # list / reconcile / rollUp / dailyRollUp / get ...
    scope_family: str  # e.g. "activity_and_fitness"
    #: Maximum span the rollup endpoints accept for this data type.
    max_rollup_days: int = 90

    @property
    def filter_name(self) -> str:
        return self.name.replace('-', '_')

    @property
    def json_field(self) -> str:
        head, *tail = self.name.split('-')
        return head + ''.join(part.capitalize() for part in tail)

    @property
    def max_daily_rollup_page(self) -> int:
        """Largest ``pageSize`` the ``dailyRollUp`` endpoint accepts."""
        return 14 if self.max_rollup_days == 14 else 90

    @property
    def time_filterable(self) -> bool:
        """False for catalog types that accept no time filter at all."""
        return self.record_type != 'Food'

    @property
    def filter_has_upper_bound(self) -> bool:
        """False when the filter grammar only supports a ``>=`` lower bound."""
        return self.time_filterable and self.name != 'electrocardiogram'

    def supports(self, operation: str) -> bool:
        return operation in self.operations


def _spec(name, record_type, ops, scope, max_rollup_days=90) -> DataTypeSpec:
    return DataTypeSpec(
        name, record_type, frozenset(ops.split()), scope, max_rollup_days
    )


_ACT = 'activity_and_fitness'
_MET = 'health_metrics_and_measurements'

#: Read-capable data types exposed by the Google Health API.
# fmt: off
DATA_TYPES: dict[str, DataTypeSpec] = {
    spec.name: spec
    for spec in (
        # -- Activity & fitness
        _spec('active-energy-burned', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('active-minutes', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT, 14),
        _spec('active-zone-minutes', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('activity-level', 'Interval', 'list reconcile', _ACT),
        _spec('altitude', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('basal-energy-burned', 'Interval', 'list reconcile', _ACT),
        _spec('calories-in-heart-rate-zone', 'Interval', 'rollUp dailyRollUp', _ACT, 14),
        _spec('daily-vo2-max', 'Daily', 'list reconcile', _ACT),
        _spec('distance', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('exercise', 'Session', 'list get reconcile', _ACT),
        _spec('floors', 'Interval', 'reconcile rollUp dailyRollUp', _ACT),
        _spec('run-vo2-max', 'Sample', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('sedentary-period', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('steps', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('swim-lengths-data', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('time-in-heart-rate-zone', 'Interval', 'list reconcile rollUp dailyRollUp', _ACT),
        _spec('total-calories', 'Interval', 'rollUp dailyRollUp', _ACT, 14),
        _spec('vo2-max', 'Sample', 'list reconcile', _ACT),
        # -- Health metrics & measurements
        _spec('blood-glucose', 'Sample', 'list get reconcile rollUp dailyRollUp', _MET),
        _spec('body-fat', 'Sample', 'list get reconcile rollUp dailyRollUp', _MET),
        _spec('core-body-temperature', 'Sample', 'list get reconcile rollUp dailyRollUp', _MET),
        _spec('daily-heart-rate-variability', 'Daily', 'list reconcile', _MET),
        _spec('daily-heart-rate-zones', 'Daily', 'list reconcile', _MET),
        _spec('daily-oxygen-saturation', 'Daily', 'list reconcile', _MET),
        _spec('daily-respiratory-rate', 'Daily', 'list reconcile', _MET),
        _spec('daily-resting-heart-rate', 'Daily', 'list reconcile', _MET),
        _spec('daily-sleep-temperature-derivations', 'Daily', 'list reconcile', _MET),
        _spec('heart-rate', 'Sample', 'list reconcile rollUp dailyRollUp', _MET, 14),
        _spec('heart-rate-variability', 'Sample', 'list reconcile', _MET),
        _spec('height', 'Sample', 'list get reconcile', _MET),
        _spec('oxygen-saturation', 'Sample', 'list reconcile', _MET),
        _spec('respiratory-rate-sleep-summary', 'Sample', 'list reconcile', _MET),
        _spec('skin-temperature-sensors', 'Sample', 'list', _MET),
        _spec('weight', 'Sample', 'list get reconcile rollUp dailyRollUp', _MET),
        # -- Sleep
        _spec('sleep', 'Session', 'list get reconcile', 'sleep'),
        # -- Nutrition
        _spec('food', 'Food', 'list get', 'nutrition'),
        _spec('food-measurement-unit', 'Food', 'list get', 'nutrition'),
        _spec('hydration-log', 'Session', 'list get reconcile rollUp dailyRollUp', 'nutrition'),
        _spec('nutrition-log', 'Session', 'list get reconcile rollUp dailyRollUp', 'nutrition'),
        # -- Heart rhythm
        _spec('electrocardiogram', 'Session', 'list', 'ecg'),
        _spec('irregular-rhythm-notification', 'Session', 'list', 'irn'),
    )
}
# fmt: on

READABLE_DATA_TYPES: list[str] = sorted(DATA_TYPES)


def _resolve(data_type: str) -> DataTypeSpec:
    try:
        return DATA_TYPES[data_type]
    except KeyError:
        raise KeyError(
            f'Unknown or non-readable data type {data_type!r}. '
            f'Known types: {", ".join(READABLE_DATA_TYPES)}'
        ) from None


@dataclass
class Record:
    """One data point plus the metadata needed to store and de-duplicate it."""

    data_type: str
    record_type: str
    source: str  # "list" | "reconcile" | "rollUp" | "dailyRollUp"
    payload: dict[str, Any]  # untouched API JSON
    id: str  # resource name when present, else data type + time
    timestamp: str | None = None  # best-effort primary time of the point
    resource_name: str | None = None  # stable API id, when present
    fetched_at: str = field(
        default_factory=lambda: datetime.now(UTC).isoformat()
    )


def _rfc3339(value: datetime) -> str:
    return as_utc(value).strftime('%Y-%m-%dT%H:%M:%SZ')


def _civil(value: datetime, tz: timezone | None = None) -> str:
    """ISO 8601 local clock time, with no offset (civil time)."""
    if value.tzinfo is not None:
        value = value.astimezone(tz) if tz else value.astimezone()
    return value.replace(tzinfo=None).strftime('%Y-%m-%dT%H:%M:%S')


def _civil_date_time(
    value: datetime, tz: timezone | None = None
) -> dict[str, Any]:
    if value.tzinfo is not None:
        value = value.astimezone(tz) if tz else value.astimezone()
    value = value.replace(tzinfo=None)
    return {
        'date': {'year': value.year, 'month': value.month, 'day': value.day},
        'time': {
            'hours': value.hour,
            'minutes': value.minute,
            'seconds': value.second,
            'nanos': 0,
        },
    }


def _flatten_civil(value: Any) -> str | None:
    """Turn a CivilDateTime/Date JSON object into an ISO string."""
    if isinstance(value, str):
        return value
    if not isinstance(value, dict):
        return None
    day = value.get('date', value)
    if not isinstance(day, dict) or 'year' not in day:
        return None
    out = f'{day["year"]:04d}-{day.get("month", 1):02d}-{day.get("day", 1):02d}'
    clock = value.get('time')
    if isinstance(clock, dict):
        out += (
            f'T{clock.get("hours", 0):02d}:'
            f'{clock.get("minutes", 0):02d}:'
            f'{clock.get("seconds", 0):02d}'
        )
    return out


# ref: https://developers.google.com/health/reference/rest
class GoogleHealthClient(BaseAPI):
    """Reads health data points from the Google Health API.

    All retrieval methods return :class:`Record` objects containing the raw API
    JSON, leaving persistence entirely to the caller.
    """

    def __init__(
        self,
        user: str = 'me',
        data_source_family: str | None = None,
        min_request_interval: float = 0.21,
        civil_timezone: timezone | None = timezone(
            timedelta(hours=5, minutes=30), name='IST'
        ),
    ):
        super().__init__(base_url=API_ROOT, token_url=TOKEN_URI)
        self.user = user
        self.data_source_family = data_source_family
        self._min_interval = min_request_interval
        self.civil_timezone = civil_timezone
        self._last_request = 0.0

    @lazy
    def access_token(self) -> str:
        return self.get_access_token_OAuth2(GOOGLE_HEALTH_ENV_CONFIG)

    def _throttle(self) -> None:
        if self._min_interval <= 0:
            return
        wait = self._min_interval - (time.monotonic() - self._last_request)
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.monotonic()

    def _request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> Any:
        url = f'{self.base_url}/{path.lstrip("/")}'

        self._throttle()
        headers = {
            'Authorization': f'Bearer {self.access_token}',
            'Accept': 'application/json',
            'Accept-Language': 'en_US',
        }
        response = requests.request(
            method,
            url,
            params=params,
            json=json_body,
            headers=headers,
            timeout=60,
        )
        response.raise_for_status()
        return response.json() if response.content else {}

    # -- Filters ----------------------------------------------------------- #

    def _build_filter(
        self,
        spec: DataTypeSpec,
        start: datetime | None,
        end: datetime | None,
    ) -> str | None:
        """Build an AIP-160 filter honouring each record type's time field.

        Only ``>=`` / ``<`` and ``AND`` are supported, and physical and civil
        time boundaries must never be mixed in one expression.
        """
        if start is None and end is None:
            return None
        name = spec.filter_name

        if spec.record_type == 'Food':
            return None  # Food entries are not time-filterable.

        if spec.record_type == 'Daily':
            field_path = f'{name}.date'
            fmt = lambda value: _civil(value, self.civil_timezone)[:10]  # noqa: E731
        elif spec.record_type == 'Sample':
            field_path = f'{name}.sample_time.physical_time'
            fmt = _rfc3339
        elif spec.name == 'sleep':
            # Sleep sessions are filtered by when the session ended.
            field_path = 'sleep.interval.end_time'
            fmt = _rfc3339
        elif spec.name == 'electrocardiogram':
            # ECG supports a lower bound only.
            return (
                f'electrocardiogram.interval.start_time >= "{_rfc3339(start)}"'
                if start
                else None
            )
        elif spec.record_type == 'Session':
            field_path = f'{name}.interval.civil_start_time'
            fmt = lambda value: _civil(value, self.civil_timezone)  # noqa: E731
        else:  # Interval
            field_path = f'{name}.interval.start_time'
            fmt = _rfc3339

        clauses = []
        if start is not None:
            clauses.append(f'{field_path} >= "{fmt(start)}"')
        if end is not None:
            clauses.append(f'{field_path} < "{fmt(end)}"')
        return ' AND '.join(clauses)

    def _source_family(self, spec: DataTypeSpec, override: str | None):
        family = override or self.data_source_family
        if family and spec.name in _NO_SOURCE_FAMILY:
            log.debug(
                'Ignoring dataSourceFamily; unsupported for %s', spec.name
            )
            return None
        return family

    @staticmethod
    def _page_size(spec: DataTypeSpec, requested: int | None) -> int:
        cap = 25 if spec.name in _SMALL_PAGE_TYPES else 10000
        return min(requested or cap, cap)

    # -- Raw data points ---------------------------------------------------- #

    def list_data_points(
        self,
        data_type: str,
        start: datetime | None = None,
        end: datetime | None = None,
        page_size: int | None = None,
        data_source_family: str | None = None,
        operation: str = 'list',
    ) -> Iterator[Record]:
        """Yield raw data points for ``data_type`` between ``start`` and ``end``.

        ``operation`` may be ``"list"`` (every stored point, including
        overlapping ones from several devices) or ``"reconcile"`` (a single
        de-duplicated stream across sources).
        """
        spec = _resolve(data_type)
        if not spec.supports(operation):
            raise UnsupportedOperation(
                f'{data_type} does not support {operation!r}; '
                f'available: {sorted(spec.operations)}'
            )

        path = f'users/{self.user}/dataTypes/{spec.name}/dataPoints'
        if operation == 'reconcile':
            path += ':reconcile'

        params: dict[str, Any] = {'pageSize': self._page_size(spec, page_size)}
        expression = self._build_filter(spec, start, end)
        if expression:
            params['filter'] = expression
        family = self._source_family(spec, data_source_family)
        if family:
            params['dataSourceFamily'] = family

        while True:
            body = self._request('GET', path, params=params)
            points = body.get('dataPoints') or []
            for point in points:
                yield self._wrap(spec, point, operation)
            token = body.get('nextPageToken')
            if not token:
                return
            params['pageToken'] = token

    # -- Aggregates --------------------------------------------------------- #

    def roll_up(
        self,
        data_type: str,
        start: datetime,
        end: datetime,
        window_size: str = '3600s',
        data_source_family: str | None = None,
    ) -> Iterator[Record]:
        """Aggregate over fixed UTC windows (``windowSize`` in seconds).

        Keep ``window_size`` at or above the data type's storage resolution
        (60s for most activity metrics) to avoid spiky, unevenly bucketed output.
        """
        spec = _resolve(data_type)
        if not spec.supports('rollUp'):
            raise UnsupportedOperation(f'{data_type} does not support rollUp')

        path = f'users/{self.user}/dataTypes/{spec.name}/dataPoints:rollUp'
        for window_start, window_end in date_windows(
            start, end, spec.max_rollup_days
        ):
            body: dict[str, Any] = {
                'range': {
                    'startTime': _rfc3339(window_start),
                    'endTime': _rfc3339(window_end),
                },
                'windowSize': window_size,
                'pageSize': 10000,
            }
            family = self._source_family(spec, data_source_family)
            if family:
                body['dataSourceFamily'] = family
            while True:
                response = self._request('POST', path, json_body=body)
                for point in response.get('rollupDataPoints', []):
                    yield self._wrap(spec, point, 'rollUp')
                token = response.get('nextPageToken')
                if not token:
                    break
                body['pageToken'] = token

    def daily_roll_up(
        self,
        data_type: str,
        start: datetime,
        end: datetime,
        window_size_days: int = 1,
        data_source_family: str | None = None,
    ) -> Iterator[Record]:
        """Aggregate across calendar days using the user's local clock.

        Prefer this over summing raw points yourself: it reconciles overlapping
        sources and handles DST shifts and timezone travel automatically.
        """
        spec = _resolve(data_type)
        if not spec.supports('dailyRollUp'):
            raise UnsupportedOperation(
                f'{data_type} does not support dailyRollUp'
            )

        path = f'users/{self.user}/dataTypes/{spec.name}/dataPoints:dailyRollUp'
        for window_start, window_end in date_windows(
            start, end, spec.max_rollup_days
        ):
            body: dict[str, Any] = {
                'range': {
                    'start': _civil_date_time(
                        window_start, self.civil_timezone
                    ),
                    'end': _civil_date_time(window_end, self.civil_timezone),
                },
                'windowSizeDays': window_size_days,
                'pageSize': spec.max_daily_rollup_page,
            }
            family = self._source_family(spec, data_source_family)
            if family:
                body['dataSourceFamily'] = family
            while True:
                response = self._request('POST', path, json_body=body)
                for point in response.get('rollupDataPoints', []):
                    yield self._wrap(spec, point, 'dailyRollUp')
                token = response.get('nextPageToken')
                if not token:
                    break
                body['pageToken'] = token

    # -- High level extraction ---------------------------------------------- #

    def extract(
        self,
        data_type: str,
        start: datetime,
        end: datetime | None = None,
        chunk_days: int = 7,
        prefer: str = 'list',
        data_source_family: str | None = None,
    ) -> Iterator[Record]:
        """Extract everything for one data type, chunking long time ranges.

        Falls back to ``dailyRollUp`` for the aggregate-only data types
        (``total-calories`` and ``calories-in-heart-rate-zone``).
        """
        spec = _resolve(data_type)
        end = end or datetime.now(UTC)
        if end <= start:
            return

        if prefer == 'dailyRollUp' and spec.supports(prefer):
            yield from self.daily_roll_up(
                spec.name, start, end, data_source_family=data_source_family
            )
            return

        if spec.supports(prefer):
            operation = prefer
        elif spec.supports('list'):
            operation = 'list'
        elif spec.supports('reconcile'):
            operation = 'reconcile'
        elif spec.supports('dailyRollUp'):
            log.info(
                '%s has no raw endpoint; falling back to dailyRollUp', spec.name
            )
            yield from self.daily_roll_up(
                spec.name, start, end, data_source_family=data_source_family
            )
            return
        else:
            raise UnsupportedOperation(f'{data_type} cannot be read')

        span = min(chunk_days, spec.max_rollup_days)
        if not spec.filter_has_upper_bound:
            # ECG accepts only a `>=` lower bound and the food catalogs accept
            # no time filter at all, so chunking would re-yield the same rows
            # once per window. Issue a single paginated request instead.
            yield from self.list_data_points(
                spec.name,
                start=start if spec.time_filterable else None,
                end=None,
                data_source_family=data_source_family,
                operation=operation,
            )
            return

        for window_start, window_end in date_windows(start, end, span):
            yield from self.list_data_points(
                spec.name,
                start=window_start,
                end=window_end,
                data_source_family=data_source_family,
                operation=operation,
            )

    def get_records(
        self,
        data_types: list[str],
        last_mtime: str | None = None,
        lookback_days: int = 30,
        prefer: str = 'list',
        chunk_days: int = 7,
    ) -> Iterator[Record]:
        """Yield records for several data types as whole local days.

        Entry point for ingestion jobs. The window runs from the local
        midnight of ``last_mtime`` (or ``lookback_days`` ago when there is no
        history) up to today's local midnight, so only complete days are
        extracted. Re-fetching the day of ``last_mtime`` is harmless because
        the upsert on ``id`` overwrites it. Data types that do not support
        ``prefer`` fall back to ``list`` / ``reconcile``.
        """
        tz = self.civil_timezone or datetime.now().astimezone().tzinfo
        end = self._local_midnight(datetime.now(tz), tz)
        if last_mtime:
            parsed = datetime.fromisoformat(last_mtime)
            # Civil timestamps carry no offset; they are local clock time.
            start = self._local_midnight(
                parsed if parsed.tzinfo else parsed.replace(tzinfo=tz), tz
            )
        else:
            start = end - timedelta(days=lookback_days)
        for data_type in data_types:
            yield from self.extract(
                data_type, start, end, chunk_days=chunk_days, prefer=prefer
            )

    @staticmethod
    def _local_midnight(value: datetime, tz: tzinfo) -> datetime:
        return value.astimezone(tz).replace(
            hour=0, minute=0, second=0, microsecond=0
        )

    # -- Record construction ------------------------------------------------ #

    def _wrap(
        self, spec: DataTypeSpec, point: dict[str, Any], source: str
    ) -> Record:
        timestamp = self._timestamp(spec, point)
        return Record(
            data_type=spec.name,
            record_type=spec.record_type,
            source=source,
            payload=point,
            id=point.get('name') or f'{spec.name}:{source}:{timestamp}',
            timestamp=timestamp,
            resource_name=point.get('name'),
        )

    @staticmethod
    def _timestamp(spec: DataTypeSpec, point: dict[str, Any]) -> str | None:
        """Best-effort primary timestamp, used for ordering and incremental sync.

        The measurement payload sits under a key named after the data type, so
        time fields are probed both there and at the top level (rollup responses
        put them at the top level).
        """
        bodies = [point]
        nested = point.get(spec.json_field)
        if isinstance(nested, dict):
            bodies.insert(0, nested)

        for body in bodies:
            interval = body.get('interval')
            if isinstance(interval, dict):
                for key in ('startTime', 'endTime'):
                    if interval.get(key):
                        return interval[key]
                for key in ('civilStartTime', 'civilEndTime'):
                    found = _flatten_civil(interval.get(key))
                    if found:
                        return found

            sample_time = body.get('sampleTime')
            if isinstance(sample_time, dict):
                if sample_time.get('physicalTime'):
                    return sample_time['physicalTime']
                found = _flatten_civil(sample_time.get('civilTime'))
                if found:
                    return found

            for key in ('startTime', 'endTime'):
                if isinstance(body.get(key), str):
                    return body[key]
            for key in ('civilStartTime', 'civilEndTime', 'date'):
                found = _flatten_civil(body.get(key))
                if found:
                    return found
        return None


if __name__ == '__main__':
    import pprint

    handler = GoogleHealthClient()
    now = datetime.now(UTC)
    pprint.pprint(
        list(
            handler.extract(
                'sleep', now - timedelta(days=2), now, prefer='reconcile'
            )
        ),
        indent=2,
    )
