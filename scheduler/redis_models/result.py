import dataclasses
import json
from collections.abc import Sequence
from datetime import datetime
from enum import Enum
from typing import Any, ClassVar, Optional

from scheduler.helpers.utils import utcnow
from scheduler.redis_models.base import StreamModel, decode_dict
from scheduler.settings import logger
from scheduler.types import ConnectionType, PipelineType, Self


class ResultType(Enum):
    SUCCESSFUL = "successful"
    FAILED = "failed"
    STOPPED = "stopped"


def _dump_return_value(value: Any) -> str:
    """Serializes a return value as JSON - a string too - so it is read back as the type it was.

    What JSON cannot represent becomes text, on its own or within a list or a dictionary.
    """
    try:
        return json.dumps(value, default=str if isinstance(value, (list, tuple, dict)) else None)
    except (TypeError, ValueError):
        if isinstance(value, datetime):
            return json.dumps(value.isoformat())
        return json.dumps(str(value.value if isinstance(value, Enum) else value))


@dataclasses.dataclass(slots=True, kw_only=True)
class Result(StreamModel):
    parent: str
    type: ResultType
    worker_name: str
    ttl: int | None = None
    name: str | None = None  # type: ignore[assignment]  # stream entries have no name
    created_at: datetime = dataclasses.field(default_factory=utcnow)
    return_value: Any | None = None
    exc_string: str | None = None

    _list_key: ClassVar[str] = ":job-results:"
    _children_key_template: ClassVar[str] = ":job-results:{}:"
    _element_key_template: ClassVar[str] = ":job-results:{}"

    def serialize(self, with_nones: bool = False) -> dict[str, str]:
        # Without the return value, which the generic serialization would not keep the type of, or would fail on.
        data = super(Result, dataclasses.replace(self, return_value=None)).serialize(with_nones=with_nones)
        if self.return_value is not None:
            data["return_value"] = _dump_return_value(self.return_value)
        return data

    @classmethod
    def create(
        cls,
        connection: ConnectionType,
        job_name: str,
        worker_name: str | None,
        _type: ResultType,
        ttl: int,
        return_value: Any = None,
        exc_string: str | None = None,
        pipeline: PipelineType | None = None,
    ) -> Self:
        """Creates a result and saves it.

        :param pipeline: Pipeline to queue the saving on, for the caller to execute, instead of saving right away.
        """
        if worker_name is None:
            logger.warning(f"Job {job_name} has no worker name, will save result with 'unknown_worker'")
            worker_name = "unknown_worker"
        result = cls(
            parent=job_name,
            ttl=ttl,
            type=_type,
            return_value=return_value,
            exc_string=exc_string,
            worker_name=worker_name,
        )
        if pipeline is not None:
            result._save_in(pipeline, ttl)
        else:
            result.save(connection)
        return result

    def save(self, connection: ConnectionType, ttl: int | None = None) -> bool:
        """Saves the result, expiring the job results stream according to the result ttl."""
        return super(Result, self).save(connection, ttl=self.ttl if ttl is None else ttl)

    @classmethod
    def fetch_latest(cls, connection: ConnectionType, job_name: str) -> Optional["Result"]:
        """Returns the latest result for given job_name.

        :param connection: Broker connection.
        :param job_name: Job name.
        :return: Result instance or None if no result is available.
        """
        return cls.fetch_latest_many(connection, [job_name]).get(job_name)

    @classmethod
    def fetch_latest_many(cls, connection: ConnectionType, job_names: Sequence[str]) -> dict[str, "Result"]:
        """Returns the latest result of each of `job_names` that has one, fetching them all in one round trip."""
        if not job_names:
            return {}
        with connection.pipeline() as pipeline:
            for job_name in job_names:
                cls.queue_fetch_latest(pipeline, job_name)
            responses: list[Any] = pipeline.execute()
        results = {job_name: cls.from_entries(response) for job_name, response in zip(job_names, responses)}
        return {job_name: result for job_name, result in results.items() if result is not None}

    @classmethod
    def queue_fetch_latest(cls, pipeline: PipelineType, job_name: str) -> None:
        """Queues reading the job's latest result on `pipeline`; `from_entries` converts the response."""
        pipeline.xrevrange(cls._children_key_template.format(job_name), "+", "-", count=1)

    @classmethod
    def from_entries(cls, entries: Any) -> Optional["Result"]:
        """Returns the first of a list of (entry id, payload) pairs, as read from the broker, or None if it is empty."""
        return cls.deserialize(decode_dict(entries[0][1], set())) if entries else None
