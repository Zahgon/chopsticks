__metaclass__ = type


class SetOps:
    """Mix-in class to provide set-like behaviour.

    Classes need only provide an _as_group() method to convert them to a
    group.

    """

    def _as_group(self):
        """Convert to a group object."""
        raise NotImplementedError()

    def _set_op(self, ano, op):
        """Perform a set operation on this group and another."""
        pass

    def union(self, ano):
        """Return the union of hosts in this group and another."""
        pass

    def intersection(self, ano):
        """Return the intersection of hosts in this group and another."""
        pass

    def difference(self, ano):
        """Return the hosts in this group not in ano."""
        pass

    def symmetric_difference(self, ano):
        """Return the hosts in this group not in ano."""
        pass

    __or__ = __add__ = union
    __and__ = intersection
    __sub__ = difference
    __xor__ = symmetric_difference
