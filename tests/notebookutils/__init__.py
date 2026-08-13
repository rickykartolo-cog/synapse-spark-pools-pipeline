"""Minimal mssparkutils shim for local pytest execution of notebook sources."""

import os


class _Runtime:
    def __init__(self, notebookname="local-notebook", pipelinejobid=None, activityrunid=None):
        self._ctx = {
            "notebookname": notebookname,
            "pipelinejobid": pipelinejobid or f"local-{os.getpid()}",
            "activityrunid": activityrunid or "local-activity",
        }

    @property
    def context(self):
        return self._ctx


class _Env:
    @staticmethod
    def getPoolName():
        return "sparkpool34-local"


class NotebookExit(Exception):
    """Raised by mssparkutils.notebook.exit so tests can capture notebook output."""
    def __init__(self, output):
        self.output = output
        super().__init__(f"Notebook exit: {output!r}")


class _Notebook:
    @staticmethod
    def exit(output):
        raise NotebookExit(output)


class _MSSparkUtils:
    def __init__(self):
        self.runtime = _Runtime()
        self.env = _Env()
        self.notebook = _Notebook()

    def set_notebook_name(self, name):
        self.runtime = _Runtime(notebookname=name)


mssparkutils = _MSSparkUtils()
