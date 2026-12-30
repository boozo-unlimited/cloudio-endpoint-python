#!/usr/bin/env python
# -*- coding: utf-8 -*-

import unittest

from cloudio.cloudio_runtime_node import CloudioRuntimeNode
from cloudio.cloudio_runtime_object import CloudioRuntimeObject


class ObjectWithInternalFields(CloudioRuntimeObject):
    """Has the class fields that Python 3.13 adds to each class, also with older versions."""
    __firstlineno__ = 42
    __static_attributes__ = ('_a', '_b')
    __some_text__ = 'text'


class TestInternalFields(unittest.TestCase):
    """Internal fields of Python (__name__) are no cloud.iO attributes."""

    def _createNode(self, cloudioObject):
        node = CloudioRuntimeNode()
        node.declareImplementedInterface(u'NodeInterface')
        node.addObject(u'Status', cloudioObject)
        cloudioObject.addAttribute(u'operatingMode', int, u'Measure')
        return node

    def _findAttribute(self, node, name):
        return node.findAttribute([name, u'attributes', u'Status', u'objects'])

    def test_findsAttribute(self):
        node = self._createNode(CloudioRuntimeObject())

        self.assertEqual(self._findAttribute(node, u'operatingMode').getName(), u'operatingMode')

    def test_findsAttributeOfObjectWithInternalFields(self):
        node = self._createNode(ObjectWithInternalFields())

        self.assertEqual(self._findAttribute(node, u'operatingMode').getName(), u'operatingMode')

    def test_internalFieldsAreNoAttributes(self):
        for cloudioObject in (CloudioRuntimeObject(), ObjectWithInternalFields()):
            self._createNode(cloudioObject)

            self.assertEqual(list(cloudioObject._internal.getAttributes()), [u'operatingMode'])

    def test_unknownAttributeIsNotFound(self):
        node = self._createNode(CloudioRuntimeObject())

        self.assertIsNone(self._findAttribute(node, u'unknown'))


if __name__ == '__main__':
    unittest.main()
