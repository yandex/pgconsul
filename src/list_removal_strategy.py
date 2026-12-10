"""Track how long current members have been absent from the active set."""

import time
from collections.abc import Iterable


class DelayedListRemovalStrategy:
    def __init__(self, delay: float):
        self._delay = delay
        self._missing_since: dict[str, float] = {}

    def removable_hosts(self, members: Iterable[str], active_hosts: set[str]) -> set[str]:
        now = time.monotonic()
        missing_hosts = set(members) - active_hosts
        self._missing_since = {host: self._missing_since.get(host, now) for host in missing_hosts}
        return {host for host, since in self._missing_since.items() if now - since >= self._delay}
