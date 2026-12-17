"""Memory guard for the upload phase of rj_cvl__osinfo_mongo.

Turning one file's chunks into a parquet plus a rebuilt PDF peaks at roughly
8-10x the file size on top of the chunks already held in memory. A few large
PDFs converted at the same time are enough to exceed the pod limit, so the
conversions share a byte budget instead of running unbounded.
"""

import threading
from functools import lru_cache

from pipelines.rj_cvl__osinfo_mongo.constants import DEFAULT_FILE_BYTES

# Peak transient memory per file byte while converting (measured: ~8-10x).
PEAK_FACTOR = 10
# Combined weight allowed in flight across all concurrent uploads.
MEMORY_BUDGET_BYTES = int(2.5 * 1024**3)


class ByteBudget:
    """Cap the combined weight of work in flight across threads.

    An item heavier than the whole budget still runs alone so nothing waits forever.
    """

    def __init__(self, capacity: int) -> None:
        """Initialize the byte budget with a maximum concurrent capacity.

        :param capacity: Maximum combined bytes allowed in flight.
        """
        self.capacity = capacity
        self.used = 0
        self.cond = threading.Condition()

    def acquire(self, weight: int) -> None:
        """Block until ``weight`` fits in the budget (or nothing else is running).

        :param weight: Estimated memory bytes for the operation.
        """
        with self.cond:
            while self.used and self.used + weight > self.capacity:
                self.cond.wait()
            self.used += weight

    def release(self, weight: int) -> None:
        """Return ``weight`` to the budget and wake up waiting threads.

        :param weight: Estimated memory bytes to release.
        """
        with self.cond:
            self.used -= weight
            self.cond.notify_all()


def upload_weight(file_length: int | None) -> int:
    """Compute budget weight of converting and uploading one file.

    :param file_length: File size in bytes (GridFS ``length``), or ``None`` if unknown.
    :returns: Estimated peak transient bytes.
    """
    return (file_length or DEFAULT_FILE_BYTES) * PEAK_FACTOR


@lru_cache(maxsize=1)
def get_upload_budget() -> ByteBudget:
    """Return the shared upload byte budget created lazily on demand.

    :returns: Shared :class:`ByteBudget` instance capped at ``MEMORY_BUDGET_BYTES``.
    """
    return ByteBudget(MEMORY_BUDGET_BYTES)
