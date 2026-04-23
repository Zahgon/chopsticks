"""An API for feeding operations asynchronously to Chopsticks."""
from __future__ import print_function
import sys
import traceback
from functools import partial
from collections import deque
from .tunnel import loop, PY2, BaseTunnel
from .group import Group, GroupOp

__metaclass__ = type


class NotCompleted(Exception):
    """No value has been received by an AsyncResult."""


class AsyncResult:
    """The deferred result of a queued operation."""

    def __init__(self):
        self._callback = None
        self._value = NotCompleted

    def with_callback(self, callback):
        """Attach a callback to be called when a value is set."""
        pass

    @property
    def value(self):
        """Get the value of the result.

        Raise NotCompleted if the task has not yet run.

        """
        pass

    def _set(self, obj):
        """Set the value of the callback."""
        self._value = obj
        if self._callback:
            try:
                self._callback(self._value)
            except Exception:
                print('Error dispatching async callback', file=sys.stderr)
                traceback.print_exc()


def iteritems(d):
    """Compatibility shim for dict iteration."""
    if PY2:
        return d.iteritems()
    else:
        return d.items()


class Queue:
    """A queue of tasks to be performed.

    Queues build on Groups and Tunnels in order to feed tasks as quickly as
    possible to all connected hosts.


    All methods accept a parameter `target`, which specifies which tunnels the
    operation should be performed with. This can be specified as a
    :class:`Tunnel` or a :class:`Group`.

    Each one returns an :class:`AsyncResult` which can be used to receive the
    result of the operation.

    """
    def __init__(self):
        self.queued = {}
        self.running = False

    def _enqueue_group(self, methname, group, args, kwargs):
        """Enqueue an operation on a Group of tunnels."""
        pass

    def _enqueue_tunnel(self, methname, tunnel, args, kwargs):
        """Enqueue an operation on a Tunnel."""
        pass

    def mkhandler(methname):
        """Create a wrapper for queueing the 'methname' operation."""
        def enqueue(self, target, *args, **kwargs):
            pass

        if PY2:
            enqueue.func_name == methname
        else:
            enqueue.__name__ = methname
        enqueue.__doc__ = (
            "Queue a :meth:`~chopsticks.tunnel.BaseTunnel.{meth}()` operation "
            "to be run on the target.".format(meth=methname).lstrip()
        )
        return enqueue

    connect = mkhandler('connect')
    call = mkhandler('call')
    fetch = mkhandler('fetch')
    put = mkhandler('put')

    del mkhandler

    # fetch is slightly different because it constructs different local paths
    # for each host:

    def fetch(self, target, remote_path, local_path=None):
        """Queue a :meth:`~chopsticks.tunnel.BaseTunnel.fetch()` operation to be run on the target.  """  # noqa
        pass

    def run(self):
        """Run all items in the queue.

        This method does not return until the queue is empty.

        """
        self.running = True
        try:
            for host, queue in iteritems(self.queued):
                if not queue:
                    continue
                queue[0]()
            loop.run()
        finally:
            self.running = False
