from __future__ import print_function
import sys
sys.path = [p for p in sys.path if p.startswith('/')]
__name__ = '__bubble__'
sys.modules[__name__] = sys.modules.pop('__main__')


def debug(msg):
    print(msg, file=sys.stderr)

# Reshuffle fds so that we can't break our transport by printing to stdout
import os
# inpipe is defined in the bootstrap command line code in tunnel.py
outfd = os.dup(1)
outpipe = os.fdopen(outfd, 'wb', 0)
sys.stdin.close()
sys.stdin = open(os.devnull, 'r')
sys.stdout.close()
sys.stdout = open(os.devnull, 'w')

PY2 = sys.version_info < (3,)
PY3 = not PY2
import threading
if PY2:
    __metaclass__ = type
    from Queue import Queue
    import cPickle as pickle

    def exec_(_code_, _globs_=None, _locs_=None):
        """Execute code in a namespace."""
        if _globs_ is None:
            frame = sys._getframe(1)
            _globs_ = frame.f_globals
            if _locs_ is None:
                _locs_ = frame.f_locals
            del frame
        elif _locs_ is None:
            _locs_ = _globs_
        exec("""exec _code_ in _globs_, _locs_""")
    range = xrange
else:
    from queue import Queue
    import pickle
    exec_ = getattr(__builtins__, 'exec')
from imp import is_builtin
import time
import struct
import imp
from collections import namedtuple
import signal
from hashlib import sha1
import traceback
from base64 import b64decode
import tempfile
import codecs


outqueue = Queue(maxsize=10)
tasks = Queue()
done = object()

running = True

Imp = namedtuple('Imp', 'exists is_pkg file source')
PREFIX = 'chopsticks://'


class Loader:
    # Imports that don't succeed after this amount of time will time out
    # This can help crash a remote process when the controller hangs, thus
    # breaking the deadlock.
    TIMEOUT = 5  # seconds

    cache = {}
    lock = threading.RLock()
    ev = threading.Condition(lock)

    def __init__(self, path):
        if not path.startswith(PREFIX):
            raise ImportError()
        self.path = path

    @classmethod
    def on_receive(cls, mod, imp):
        pass

    def _raw_get(self, fullname):
        with self.lock:
            if fullname in self.cache:
                return self.cache[fullname]
            send_msg(OP_IMP, 0, {'imp': fullname})
            start = time.time()
            self.ev.wait(timeout=self.TIMEOUT)
            delay = time.time() - start
            if delay >= self.TIMEOUT:
                raise IOError(
                    'Timed out after %ds waiting for import %r'
                    % (self.TIMEOUT, fullname)
                )
            try:
                imp = self.cache[fullname]
            except KeyError:
                raise IOError(
                    'Did not find %s in %s' % (fullname, self.cache)
                )
        return imp

    def get(self, fullname):
        if isinstance(fullname, str) and is_builtin(fullname) != 0:
            raise ImportError()
        imp = self._raw_get(fullname)
        if not imp.exists:
            raise ImportError()
        return imp

    def find_module(self, fullname, path=None):
        pass

    def load_module(self, fullname):
        pass

    def is_package(self, fullname):
        pass

    def get_source(self, fullname):
        pass

    def get_data(self, path):
        """Get package data from host."""
        mod = self.path.rsplit('/', 2)[-2]
        relpath = path[len(self.path):]
        imp = self.get((mod, relpath))
        return imp.source


sys.path.append(PREFIX)
sys.path_hooks.append(Loader)


def transmit_errors(func):
    pass


@transmit_errors
def handle_call_threaded(req_id, data):
    pass


@transmit_errors
def handle_call_thread(req_id, data):
    pass


@transmit_errors
def handle_call_queued(req_id, data):
    pass


OP_CALL = 0
OP_RET = 1
OP_EXC = 2
OP_IMP = 3
OP_FETCH_BEGIN = 4
OP_FETCH_DATA = 5
OP_FETCH_END = 6
OP_PUT_BEGIN = 7
OP_PUT_DATA = 8
OP_PUT_END = 9
OP_START = 10


# FIXME: handle_call_queued seems to deadlock!
handle_call = handle_call_threaded


@transmit_errors
def handle_fetch(req_id, path):
    """Fetch a file by path."""
    pass


def do_fetch(req_id, path):
    """Send chunks of a file to the orchestration host."""
    pass


@transmit_errors
def do_call(req_id, callable, args=(), kwargs={}):
    ret = callable(*args, **kwargs)
    send_msg(
        OP_RET,
        req_id,
        {
            'ret': ret,
            # 'callable': callable.__module__ + '.' + callable.__name__
        }
    )


def handle_imp(req_id, mod, exists, is_pkg, file, source):
    pass


active_puts = {}


def force_str(s):
    if not isinstance(s, str):
        return s.decode()
    return s


@transmit_errors
def handle_begin_put(req_id, path, mode):
    pass


@transmit_errors
def handle_put_data(req_id, data):
    pass


class ChecksumMismatch(Exception):
    pass


@transmit_errors
def handle_end_put(req_id, sha1sum):
    pass


def handle_start(req_id, host, path, depthlimit):
    pass


HEADER = struct.Struct('!LLbb')

MSG_BYTES = 1
MSG_PENCODE = 2


def send_msg(op, req_id, data):
    """Send a message to the orchestration host.

    We can send either bytes or JSON-encoded structured data; the opcode will
    determine which.

    """
    if isinstance(data, bytes):
        fmt = MSG_BYTES
    else:
        fmt = MSG_PENCODE
        data = pencode(data)
    chunk = HEADER.pack(len(data), req_id, op, fmt) + data
    outqueue.put(chunk)


def read_msg():
    buf = inpipe.read(HEADER.size)
    if not buf:
        return
    (size, req_id, op, fmt) = HEADER.unpack(buf)
    data = inpipe.read(size)
    if fmt == MSG_BYTES:
        obj = {'data': data}
    elif fmt == MSG_PENCODE:
        obj = pdecode(data)
    else:
        debug('Unknown message format %s' % fmt)
        return
    return (req_id, op, obj)


HANDLERS = {
    OP_CALL: handle_call,
    OP_IMP: handle_imp,
    OP_FETCH_BEGIN: handle_fetch,
    OP_PUT_BEGIN: handle_begin_put,
    OP_PUT_DATA: handle_put_data,
    OP_PUT_END: handle_end_put,
    OP_START: handle_start,
}

def reader():
    try:
        while True:
            msg = read_msg()
            if msg is None:
                break
            req_id, op, params = msg
            if PY2:
                params = dict((str(k), v) for k, v in params.iteritems())
            else:
                params = dict((force_str(k), v) for k, v in params.items())
            HANDLERS[op](req_id, **params)
    finally:
        outqueue.put(done)
        tasks.put(done)


def writer():
    while True:
        msg = outqueue.get()
        if msg is done:
            break
        outpipe.write(msg)



def run():
    for func in (reader, writer):
        threading.Thread(target=func).start()

    while True:
        task = tasks.get()
        if task is done:
            break
        do_call(*task)


# The source code from chopsticks.pencode will be substituted here
# We do this at the end to minimise changes to line numbers
{{ PENCODE }}

run()
