import unittest

from tests.context import collect


class TestI12260(unittest.TestCase):
    def test_ready(self):
        self.assertTrue(callable(collect))
