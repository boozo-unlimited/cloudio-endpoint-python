#!/usr/bin/env python
# -*- coding: utf-8 -*-

import json
import shutil
import tempfile
import threading
import time
import unittest
from unittest import mock

import cloudio.endpoint.endpoint as endpointModule
from cloudio import mqtt_helpers
from cloudio.cloudio_runtime_node import CloudioRuntimeNode
from cloudio.cloudio_runtime_object import CloudioRuntimeObject
from cloudio.endpoint import CloudioEndpoint
from cloudio.pending_update import PendingUpdate
from cloudio.properties_endpoint_configuration import PropertiesEndpointConfiguration

TIMEOUT = 10.0          # [s] Longest time to wait for something that has to happen
LIVE_VALUE = 100000     # Values from here on are current updates, smaller ones are stored messages


def waitFor(condition, timeout=TIMEOUT):
    """Waits until the condition is true. Returns False if this does not happen in time."""
    end = time.time() + timeout
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.005)
    return bool(condition())


class SlowMqttClient(object):
    """Replaces MqttReconnectClient. Each message takes some time, as with a real broker."""

    MQTT_ERR_SUCCESS = 0

    def __init__(self, host, clientId='', clean_session=True, options=None):
        self.online = True
        self.delay = 0.0
        self.published = []             # Values in the order they were sent
        self.disconnectAfter = None     # Number of messages until the connection gets lost
        self.failingValues = []         # Publishing these values raises an exception

    def setOnConnectedCallback(self, callback):
        pass

    def setOnMessageCallback(self, callback):
        pass

    def start(self):
        pass

    def stop(self):
        self.online = False

    def isConnected(self):
        return self.online

    def publish(self, topic, payload, qos=0, retain=False):
        if not self.online:
            return False
        value = json.loads(payload)['value']
        if value in self.failingValues:
            raise ValueError('Can not publish %d' % value)
        time.sleep(self.delay)
        self.published.append(value)
        if self.disconnectAfter is not None and len(self.published) >= self.disconnectAfter:
            self.disconnectAfter = None
            self.online = False
        return True


class TestResendStoredMessages(unittest.TestCase):
    """Messages that were stored without a connection are sent later, without blocking new updates."""

    def setUp(self):
        configuration = PropertiesEndpointConfiguration({
            u'ch.hevs.cloudio.endpoint.hostUri': u'localhost',
            u'ch.hevs.cloudio.endpoint.persistence': u'memory',
        })
        with mock.patch.object(endpointModule.mqtt, 'MqttReconnectClient', SlowMqttClient):
            self.endpoint = CloudioEndpoint(u'test-endpoint', configuration)
        self.addCleanup(self.endpoint.close)
        self.client = self.endpoint._client

        node = CloudioRuntimeNode()
        node.declareImplementedInterface(u'NodeInterface')
        status = CloudioRuntimeObject()
        node.addObject(u'Status', status)
        status.addAttribute(u'counter', int, u'Measure')
        self.endpoint.addNode(u'Machine', node)
        self.attribute = node.findAttribute([u'counter', u'attributes', u'Status', u'objects'])
        self.endpoint._endPointIsReady = True

    def storeMessages(self, count):
        """Stores messages with the values 0 to count - 1. The newest is stored first."""
        for value in reversed(range(count)):
            self.endpoint.persistence.put(
                'PendingUpdate-test-endpoint;nodes;Machine;objects;Status;attributes;counter-%d.5' % (999990 + value),
                PendingUpdate(json.dumps({'type': 'Integer', 'value': value})))

    def storedCount(self):
        return len(self.endpoint.persistence.keys())

    def resent(self):
        return [value for value in list(self.client.published) if value < LIVE_VALUE]

    def test_updatesAreNotBlocked(self):
        self.storeMessages(100)
        self.client.delay = 0.02        # 2 seconds for all stored messages

        durations = []
        for i in range(10):
            start = time.time()
            self.attribute.setValue(LIVE_VALUE + i)
            durations.append(time.time() - start)

        self.assertLess(max(durations), 0.5)
        self.assertGreater(self.storedCount(), 0)
        self.assertTrue(waitFor(lambda: self.storedCount() == 0))

    def test_sentOnceAndOldestFirst(self):
        self.storeMessages(100)
        self.client.delay = 0.001

        # Several threads change the attribute while the messages are sent
        threads = [threading.Thread(target=self.attribute.setValue, args=(LIVE_VALUE + i,)) for i in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertTrue(waitFor(lambda: self.storedCount() == 0))
        self.assertEqual(self.resent(), list(range(100)))

    def test_continuesAfterConnectionLoss(self):
        self.storeMessages(50)
        self.client.disconnectAfter = 21        # The current update and 20 stored messages
        self.attribute.setValue(LIVE_VALUE)

        self.assertTrue(waitFor(lambda: not self.client.online))
        time.sleep(0.1)
        self.assertEqual(self.storedCount(), 30)

        self.attribute.setValue(LIVE_VALUE + 1)     # Offline: gets stored too
        self.assertEqual(self.storedCount(), 31)

        self.client.online = True
        self.attribute.setValue(LIVE_VALUE + 2)
        self.assertTrue(waitFor(lambda: self.storedCount() == 0))
        self.assertEqual(self.resent(), list(range(50)))
        self.assertEqual(self.client.published.count(LIVE_VALUE + 1), 1)

    def test_errorDoesNotEndTheThread(self):
        self.storeMessages(10)
        self.client.failingValues = [3]
        self.attribute.setValue(LIVE_VALUE)

        # The other messages are sent, the failed one stays stored
        self.assertTrue(waitFor(lambda: self.storedCount() == 1))
        self.assertEqual(self.resent(), [0, 1, 2, 4, 5, 6, 7, 8, 9])

        self.client.failingValues = []
        self.attribute.setValue(LIVE_VALUE + 1)
        self.assertTrue(waitFor(lambda: self.storedCount() == 0))
        self.assertEqual(self.resent()[-1], 3)

    def test_closeEndsTheThread(self):
        self.storeMessages(200)
        self.client.delay = 0.02
        self.attribute.setValue(LIVE_VALUE)
        self.assertTrue(waitFor(lambda: len(self.client.published) > 3))

        self.endpoint.close()
        self.assertTrue(waitFor(lambda: not self.endpoint._resendThread.is_alive(), 2.0))
        self.assertGreater(self.storedCount(), 0)

    def test_otherEntriesAreKept(self):
        self.endpoint.persistence.put('something-else', PendingUpdate('{}'))
        self.storeMessages(3)
        self.attribute.setValue(LIVE_VALUE)

        self.assertTrue(waitFor(lambda: self.storedCount() == 1))
        self.assertEqual(self.endpoint.persistence.keys(), ['something-else'])


class TestMemoryPersistence(unittest.TestCase):
    def test_accessByTwoThreads(self):
        """Reading the keys while another thread stores messages must not fail."""
        persistence = mqtt_helpers.MemoryPersistence()
        stop = threading.Event()

        def store():
            i = 0
            while not stop.is_set():
                persistence.put('key-%d' % (i % 5000), PendingUpdate('x'))
                persistence.remove('key-%d' % ((i + 2500) % 5000))
                i += 1

        thread = threading.Thread(target=store)
        thread.start()
        try:
            end = time.time() + 1.0
            while time.time() < end:
                persistence.keys()
        finally:
            stop.set()
            thread.join()


class TestFilePersistence(unittest.TestCase):
    def test_incompleteFilesAreIgnored(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory)
        persistence = mqtt_helpers.MqttDefaultFilePersistence(directory)
        persistence.open('client', 'server')

        persistence.put('key-1', PendingUpdate(u'{"value": 1}'))
        persistence.put('key-1', PendingUpdate(u'{"value": 2}'))    # Replaces the first one
        with open(persistence._keyFileName('key-2.tmp'), 'w') as file:
            file.write('{"val')

        self.assertEqual(persistence.keys(), ['key-1'])
        self.assertEqual(persistence.get('key-1').getHeaderBytes(), u'{"value": 2}')


if __name__ == '__main__':
    unittest.main()
