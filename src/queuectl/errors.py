"""Errors the CLI turns into a message on stderr and a non-zero exit code."""

from __future__ import annotations


class QueueError(Exception):
    """Base class for expected, user-facing failures."""


class InvalidJob(QueueError):
    pass


class DuplicateJob(QueueError):
    pass


class JobNotFound(QueueError):
    pass


class InvalidConfig(QueueError):
    pass
