"""Stable failure categories for supervised decoder workers."""


class WorkerLimitError(RuntimeError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)
