import time
import threading
from datetime import datetime, timezone


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"

    def __init__(self, failure_threshold: int = 5, recovery_timeout: int = 120):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.state = self.CLOSED
        self.failure_count = 0
        self.success_count = 0
        self.last_failure_time: float | None = None
        self._lock = threading.Lock()

    def record_failure(self) -> None:
        with self._lock:
            self.failure_count += 1
            self.last_failure_time = time.time()
            if self.state == self.HALF_OPEN:
                self.state = self.OPEN
            elif self.failure_count >= self.failure_threshold:
                self.state = self.OPEN

    def record_success(self) -> None:
        with self._lock:
            self.failure_count = 0
            self.success_count += 1
            if self.state == self.HALF_OPEN:
                self.state = self.CLOSED

    def is_open(self) -> bool:
        with self._lock:
            if self.state == self.CLOSED:
                return False
            if self.state == self.OPEN:
                if self.last_failure_time and (
                    time.time() - self.last_failure_time >= self.recovery_timeout
                ):
                    self.state = self.HALF_OPEN
                    return False
                return True
            if self.state == self.HALF_OPEN:
                return False
            return False

    def get_state(self) -> str:
        with self._lock:
            if self.state == self.OPEN and self.last_failure_time:
                if time.time() - self.last_failure_time >= self.recovery_timeout:
                    self.state = self.HALF_OPEN
                    return self.HALF_OPEN
            return self.state

    def reset(self) -> None:
        with self._lock:
            self.failure_count = 0
            self.success_count = 0
            self.state = self.CLOSED
            self.last_failure_time = None
