import dataclasses
import json
from collections.abc import Collection, Iterable, Sequence
from datetime import UTC, datetime
from enum import Enum
from typing import Any, ClassVar, cast, overload

from scheduler.settings import logger
from scheduler.types import ConnectionType, PipelineType, Self

MAX_KEYS = 1000


@overload
def as_str(v: bytes | str) -> str: ...


@overload
def as_str(v: bytes | str | None) -> str | None: ...


def as_str(v: bytes | str | None) -> str | None:
    """Converts a `bytes` value to a string using `utf-8`.

    :param v: The value (None/bytes/str)
    :raises: ValueError: If the value is not `bytes` or `str`
    :returns: Either the decoded string or None
    """
    if v is None or isinstance(v, str):
        return v
    if isinstance(v, bytes):
        return v.decode("utf-8")
    raise ValueError(f"Unknown type {type(v)} for `{v}`.")


def decode_dict(d: dict[bytes, bytes], exclude_keys: set[str]) -> dict[str, str]:
    return {k.decode(): v.decode() for (k, v) in d.items() if k.decode() not in exclude_keys}


def _serialize(value: Any) -> Any | None:
    if value is None:
        return None
    if isinstance(value, bool):
        value = int(value)
    elif isinstance(value, Enum):
        value = value.value
    elif isinstance(value, datetime):
        value = value.isoformat()
    elif isinstance(value, dict):
        value = json.dumps(value)
    elif isinstance(value, (int, float)):
        return value
    elif isinstance(value, (list, set, tuple)):
        return json.dumps(value, default=str)
    return str(value)


def _deserialize(value: bytes | str | None, _type: Any) -> Any:
    if value is None:
        return None
    try:
        if _type is str or _type == str | None:
            return as_str(value)
        if _type is datetime or _type == datetime | None:
            return datetime.fromisoformat(as_str(value))
        elif _type is bool:
            return bool(int(value))
        elif _type is int or _type == int | None:
            return int(value)
        elif _type is float or _type == float | None:
            return float(value)
        elif _type in {list[str], list[str] | None, list[int] | None, dict[str, str]} or _type == Any | None:
            return json.loads(value)
        elif issubclass(_type, Enum):
            return _type(as_str(value))
    except (ValueError, TypeError) as e:
        logger.warning(f"Failed to deserialize {value!r} as {_type}: {e}")
    return value


@dataclasses.dataclass(slots=True, kw_only=True)
class BaseModel:
    name: str
    _element_key_template: ClassVar[str] = ":element:{}"
    # fields that are not serializable using the method above and should be dealt with in the subclass
    # e.g., args/kwargs for a job
    _non_serializable_fields: ClassVar[set[str]] = set()

    @classmethod
    def key_for(cls, name: str) -> str:
        return cls._element_key_template.format(name)

    @property
    def _key(self) -> str:
        return self._element_key_template.format(self.name)

    def serialize(self, with_nones: bool = False) -> dict[str, str]:
        data = dataclasses.asdict(
            self, dict_factory=lambda fields: {key: value for (key, value) in fields if not key.startswith("_")}
        )
        if not with_nones:
            data = {k: v for k, v in data.items() if v is not None and k not in self._non_serializable_fields}
        for k in data:
            data[k] = _serialize(data[k])
        return data

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Self:
        types = {f.name: f.type for f in dataclasses.fields(cls) if f.name not in cls._non_serializable_fields}
        for k, v in data.items():
            if k in cls._non_serializable_fields:
                continue
            if k not in types:
                logger.warning(f"Unknown field {k} in {cls.__name__}")
                continue
            data[k] = _deserialize(v, types[k])
        res = cls(**data)
        return res


@dataclasses.dataclass(slots=True, kw_only=True)
class HashModel(BaseModel):
    created_at: datetime | None = None
    parent: str | None = None
    _dirty_fields: set[str] = dataclasses.field(default_factory=set)  # fields that were changed
    _save_all: bool = True  # Save all fields to broker, after init, or after delete
    _list_key: ClassVar[str] = ":list_all:"
    _children_key_template: ClassVar[str] = ":children:{}:"

    def __post_init__(self) -> None:
        self._dirty_fields = set()
        self._save_all = True

    def __setattr__(self, key: str, value: Any) -> None:
        if not key.startswith("_") and hasattr(self, "_dirty_fields"):
            self._dirty_fields.add(key)
        super(HashModel, self).__setattr__(key, value)

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Self:
        instance = super(HashModel, cls).deserialize(data)
        instance._dirty_fields = set()
        instance._save_all = False
        return instance

    @property
    def _parent_key(self) -> str | None:
        if self.parent is None:
            return None
        return self._children_key_template.format(self.parent)

    @classmethod
    def all_names(cls, connection: ConnectionType, parent: str | None = None) -> Collection[str]:
        collection_key = cls._children_key_template.format(parent) if parent else cls._list_key
        collection_members = cast(set[bytes], connection.smembers(collection_key))
        return [r.decode() for r in collection_members]

    @classmethod
    def all(cls, connection: ConnectionType, parent: str | None = None) -> list[Self]:
        items = cls.get_many(list(cls.all_names(connection, parent)), connection)
        return [item for item in items if item is not None]

    @classmethod
    def exists(cls, name: str, connection: ConnectionType) -> bool:
        if name is None:
            return False
        return cast(int, connection.exists(cls._element_key_template.format(name))) > 0

    @classmethod
    def exists_many(cls, names: Sequence[str], connection: ConnectionType) -> list[bool]:
        """Returns whether each of `names` exists, checking them all in one round trip."""
        if not names:
            return []
        with connection.pipeline() as pipeline:
            for name in names:
                pipeline.exists(cls._element_key_template.format(name))
            return [bool(found) for found in pipeline.execute()]

    @classmethod
    def delete_many(cls, names: list[str], connection: ConnectionType) -> None:
        with connection.pipeline() as pipeline:
            for name in names:
                pipeline.delete(cls._element_key_template.format(name))
            pipeline.execute()

    @classmethod
    def get(cls, name: str, connection: ConnectionType) -> Self | None:
        value = cast(dict[bytes, bytes], connection.hgetall(cls._element_key_template.format(name)))
        return cls._deserialize_or_none(name, value)

    @classmethod
    def get_many(cls, names: Sequence[str], connection: ConnectionType) -> list[Self | None]:
        with connection.pipeline() as pipeline:
            for name in names:
                pipeline.hgetall(cls._element_key_template.format(name))
            values = pipeline.execute()
        return [cls._deserialize_or_none(name, value) for name, value in zip(names, values)]

    @classmethod
    def _deserialize_or_none(cls, name: str, value: dict[bytes, bytes]) -> Self | None:
        """Deserializes a record read from the broker; None if it is missing, or unreadable - which is logged."""
        if not value:
            return None
        try:
            return cls.deserialize(decode_dict(value, set()))
        except Exception as e:
            logger.warning(f"Failed to deserialize {name}: {e}", exc_info=True)
            return None

    def _index_keys(self) -> list[str]:
        """Keys of the sets listing this model's name, kept up to date by `save` and `delete`."""
        keys = [self._list_key]
        if self._parent_key is not None:
            keys.append(self._parent_key)
        return keys

    def save(self, connection: ConnectionType, save_all: bool = False) -> None:
        with connection.pipeline() as pipeline:
            self._save_in(pipeline, save_all)
            pipeline.execute()

    def _save_in(self, pipeline: PipelineType, save_all: bool = False) -> None:
        """Queues the commands saving the model on `pipeline`, for the caller to execute along with its own.

        (Calling `save()` with a pipeline would not do: `pipeline.pipeline()` opens a separate one.)
        """
        save_all = save_all or self._save_all
        for key in self._index_keys():
            pipeline.sadd(key, self.name)
        mapping = self.serialize(with_nones=True)
        if not save_all:
            mapping = {k: v for k, v in mapping.items() if k in self._dirty_fields}
        none_values = {k for k, v in mapping.items() if v is None}
        if none_values:
            pipeline.hdel(self._key, *none_values)
        mapping = {k: v for k, v in mapping.items() if v is not None}
        if mapping:
            pipeline.hset(self._key, mapping=cast(dict[Any, Any], mapping))
        self._dirty_fields = set()
        self._save_all = False

    def delete(self, connection: ConnectionType) -> None:
        with connection.pipeline() as pipeline:
            self._delete_in(pipeline)
            pipeline.execute()

    @classmethod
    def delete_all(cls, models: Iterable[Self], connection: ConnectionType) -> None:
        """Deletes `models` - their records and their entries in the index sets - in one round trip."""
        with connection.pipeline() as pipeline:
            for model in models:
                model._delete_in(pipeline)
            pipeline.execute()

    def _delete_in(self, pipeline: PipelineType) -> None:
        """Queues the commands deleting the model on `pipeline`, for the caller to execute along with its own."""
        for key in self._index_keys():
            pipeline.srem(key, self.name)
        pipeline.delete(self._key)
        self._save_all = True

    @classmethod
    def count(cls, connection: ConnectionType, parent: str | None = None) -> int:
        if parent is not None:
            result = connection.scard(cls._children_key_template.format(parent))
        else:
            result = connection.scard(cls._list_key)
        return cast(int, result)

    def get_field(self, field: str, connection: ConnectionType) -> Any:
        types = {f.name: f.type for f in dataclasses.fields(self)}
        res = cast(bytes | None, connection.hget(self._key, field))
        return _deserialize(res, types[field])

    def set_field(self, field: str, value: Any, connection: ConnectionType, set_attribute: bool = True) -> None:
        if not hasattr(self, field):
            raise AttributeError(f"Field {field} does not exist")
        if set_attribute:
            setattr(self, field, value)
        if value is None:
            connection.hdel(self._key, field)
            return
        value = _serialize(value)
        connection.hset(self._key, field, value)


@dataclasses.dataclass(slots=True, kw_only=True)
class StreamModel(BaseModel):
    parent: str
    created_at: datetime = dataclasses.field(default_factory=lambda: datetime.now(UTC))
    _children_key_template: ClassVar[str] = ":children:{}:"

    @property
    def _parent_key(self) -> str:
        return self._children_key_template.format(self.parent)

    @classmethod
    def all(cls, connection: ConnectionType, parent: str) -> list[Self]:
        key = cls._children_key_template.format(parent)
        results = cast(list[tuple[bytes, dict[bytes, bytes]]], connection.xrevrange(key, "+", "-"))
        return [cls.deserialize(decode_dict(result[1], exclude_keys=set())) for result in results]

    def save(self, connection: ConnectionType, ttl: int | None = None) -> bool:
        """Append the model to its parent stream and apply `ttl` to the stream key.

        :param connection: Broker connection.
        :param ttl: `0` deletes the stream instead of writing to it, a negative value keeps it indefinitely,
            a positive value expires the stream after that many seconds, and `None` leaves the expiry untouched.
        :returns: Whether an entry was written to the stream.
        """
        with connection.pipeline() as pipeline:
            self._save_in(pipeline, ttl)
            result = pipeline.execute()[0]
        return ttl != 0 and bool(result)

    def _save_in(self, pipeline: PipelineType, ttl: int | None = None) -> None:
        """Queues the commands of `save` on `pipeline`, for the caller to execute along with its own."""
        if ttl == 0:
            pipeline.delete(self._parent_key)
            return
        pipeline.xadd(self._parent_key, cast(dict[Any, Any], self.serialize()), maxlen=10)
        if ttl is None:
            return
        if ttl > 0:
            pipeline.expire(self._parent_key, ttl)
        else:
            pipeline.persist(self._parent_key)
