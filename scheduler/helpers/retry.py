import dataclasses
from collections.abc import Sequence


@dataclasses.dataclass(frozen=True, slots=True)
class Retry:
    """How often a failed job runs again.

    :param max: Number of attempts after the first
    :param intervals: Seconds to wait before each of them, or one number for all. If there are fewer than `max`, the last one
        repeats.
    """

    max: int
    intervals: int | Sequence[int] = 0

    def __post_init__(self) -> None:
        if not _is_int(self.max) or self.max < 1:
            raise ValueError(f"Retry `max` must be a positive integer, but received {self.max!r}")
        intervals = [self.intervals] if isinstance(self.intervals, int) else self.intervals
        if (
            isinstance(intervals, str)
            or not isinstance(intervals, Sequence)
            or not intervals
            or not all(_is_int(interval) and interval >= 0 for interval in intervals)
        ):
            raise ValueError(
                f"Retry `intervals` must be a number of seconds or a list of them, but received {self.intervals!r}"
            )
        object.__setattr__(self, "intervals", list(intervals))


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)
