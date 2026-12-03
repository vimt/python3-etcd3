"""
Tests for utility functions.
"""

import etcd3.utils


class TestUtils:
    def test_prefix_range_end(self):
        assert etcd3.utils.prefix_range_end(b"foo") == b"fop"
        # As the Go client: the bytes after the incremented one are dropped
        # (b"ac\xff" would also cover b"ac", which is not under b"ab\xff").
        assert etcd3.utils.prefix_range_end(b"ab\xff") == b"ac"
        assert etcd3.utils.prefix_range_end(b"a\xff\xff\xff\xff\xff") == b"b"
        assert etcd3.utils.prefix_range_end(b"\xff\xff") == b"\0"

    def test_to_bytes(self):
        assert isinstance(etcd3.utils.to_bytes(b"doot"), bytes) is True
        assert isinstance(etcd3.utils.to_bytes("doot"), bytes) is True
        assert etcd3.utils.to_bytes(b"doot") == b"doot"
        assert etcd3.utils.to_bytes("doot") == b"doot"
