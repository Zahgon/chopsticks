from __future__ import print_function
import sys
import os
import fcntl
import struct
import weakref
from threading import RLock
from select import select

from .pencode import pencode, pdecode

__metaclass__ = type

PY2 = sys.version_info < (3,)


if PY2:
    bytes = str


def nonblocking_fd(fd):
    pass


HEADER = struct.Struct('!LLbb')

MSG_BYTES = 1
MSG_PENCODE = 2


class MessageReader:
    """Read whole JSON messages from a fd using a chunked protocol."""
    def __init__(self, ioloop, fd, tunnel):
        self.loop = ioloop
        self.fd = nonblocking_fd(fd)
        self.tunnel = weakref.ref(tunnel)
        self.buf = b''
        self.need = HEADER.size
        self.msgsize = None

    @property
    def callback(self):
        tun = self.tunnel()
        if tun:
            return tun.on_message
        return self._abort

    @property
    def errback(self):
        tun = self.tunnel()
        if tun:
            return tun.on_error
        return self._abort

    def _abort(self, *args):
        pass

    def on_data(self):
        pass

    def _check(self):
        """Check if the message size has been reached."""
        pass

    def start(self):
        self.running = True
        self.loop.want_read(self.fd, self.on_data)

    def stop(self):
        self.running = False
        self.loop.abort_read(self.fd)


class MessageWriter:
    def __init__(self, ioloop, fd):
        self.loop = ioloop
        self.fd = nonblocking_fd(fd)
        self.queue = []
        self.iter = None
        self.chunk = b''

    def _encode(self, op, req_id, data):
        """Encode the given message."""
        if isinstance(data, dict):
            data = pencode(data)
            fmt = MSG_PENCODE
        else:
            fmt = MSG_BYTES

        return HEADER.pack(len(data), req_id, op, fmt) + data

    def write(self, op, req_id, data):
        self.write_raw(self._encode(op, req_id, data))

    def write_raw(self, bytes):
        """Write a byte string to the fd."""
        self.queue.append(bytes)
        self.loop.want_write(self.fd, self.on_write)

    def write_iter(self, iterable):
        """Write messages from an iterable to the stream.

        Each message must be JSON-serializable.

        """
        self.queue.append(iterable)
        self.loop.want_write(self.fd, self.on_write)

    def on_write(self):
        pass

    def stop(self):
        self.loop.abort_write(self.fd)
        del self.queue[:]


class StderrReader:
    """Echo stderr to the console, prefixed by hostname."""
    def __init__(self, ioloop, fd, host):
        self.loop = ioloop
        self.fd = nonblocking_fd(fd)
        self.host = host
        self.buf = b''
        self.loop.want_read(self.fd, self.on_data)

    def on_data(self):
        pass

    def println(self, l):
        if not PY2:
            l = l.decode('utf8')
        if sys.stderr.isatty():
            fmt = '\x1b[31m[{host}]\x1b[0m {l}'
        else:
            fmt = '[{host}] {l}'
        msg = fmt.format(host=self.host, l=l)
        print(msg, file=sys.stderr)

    def _check(self):
        pass

    def _flush(self):
        """Flush the buffer."""
        if self.buf:
            self.println(self.buf)
            self.buf = b''

    def stop(self):
        self.loop.abort_read(self.fd)
        self._flush()

    def __del__(self):
        self.stop()


class IOLoop:
    """An IO loop allowing the servicing of multiple tunnels with one thread.

    There are many event loops available in Python; this one is particularly
    crude, but avoids introducing another dependency.

    """
    def __init__(self):
        self.read = {}
        self.write = {}
        self.err = {}
        self.result = None
        self.running = False
        self.breakr, self.breakw = os.pipe()

        # Maintain a lock so that only one thread can be running the loop
        # at once. This makes the loop re-entrant (but the way the loop is
        # called is not yet threadsafe).
        self.lock = RLock()

        # Hold a reference to os functions we need in shutting down
        self.os_write = os.write
        self.os_read = os.read

    def want_write(self, fd, callback):
        self.write[fd] = callback
        self.break_select()

    def want_read(self, fd, callback):
        self.read[fd] = callback
        self.break_select()

    def abort_read(self, fd):
        if self.read.pop(fd, None) is not None:
            self.break_select()

    def abort_write(self, fd):
        if self.write.pop(fd, None) is not None:
            self.break_select()

    def break_select(self):
        """Cause the select.select() to break to pick up new fds.

        This is done by including a pipe in the fds passed to select, to which
        we can write. Writing to this pipe will cause select to return early.
        The bytes written are discarded.

        """
        if self.running:
            self.os_write(self.breakw, b'x')

    def step(self):
        rfds = list(self.read) + [self.breakr]
        wfds = list(self.write)
        rs, ws, xs = select(rfds, wfds, rfds + wfds)
        if self.breakr in rs:
            rs.remove(self.breakr)
            self.os_read(self.breakr, 512)
        for x in xs:
            self.write.pop(x, None)
            reader = self.read.pop(x, None)
            if reader:
                reader.errback('Error on stream')
        for r in rs:
            self.read.pop(r)()
        for w in ws:
            self.write.pop(w)()

    def reader(self, *args, **kwargs):
        return MessageReader(self, *args, **kwargs)

    def writer(self, *args, **kwargs):
        return MessageWriter(self, *args, **kwargs)

    def stop(self, result=None):
        self.running = False
        self.result = result

    def run(self):
        with self.lock:
            self.result = None
            self.running = True
            while self.running and (self.read or self.write):
                self.step()
        return self.result
