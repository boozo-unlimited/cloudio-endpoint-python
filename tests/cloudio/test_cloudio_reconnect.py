#!/usr/bin/env python
# -*- coding: utf-8 -*-

import time
import logging
import threading
import unittest
from unittest import mock

from cloudio import mqtt_helpers

# Python 3.9 removed isAlive(). Allows to run these tests with newer versions too.
if not hasattr(threading.Thread, 'isAlive'):
    threading.Thread.isAlive = threading.Thread.is_alive

TIMEOUT = 3.0           # [s] Longest time to wait for something that has to happen


def waitFor(condition, timeout=TIMEOUT):
    """Waits until the condition is true. Returns False if this does not happen in time."""
    end = time.time() + timeout
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.005)
    return bool(condition())


class FakeTime(object):
    """Replaces the time module in mqtt_helpers: connect() waits one second after each connection."""
    @staticmethod
    def sleep(seconds):
        time.sleep(min(seconds, 0.02))


class FakePahoClient(object):
    """Replaces paho.mqtt.client.Client. Does not need a broker."""

    instances = []
    connectErrors = []      # Exceptions raised by the next connect() calls, one for each call

    @classmethod
    def reset(cls):
        cls.instances = []
        cls.connectErrors = []

    def __init__(self, client_id='', clean_session=True):
        self.on_connect = None
        self.on_disconnect = None
        self.on_message = None
        self.disconnected = False
        self.loopStopped = False
        FakePahoClient.instances.append(self)

    def connect(self, host, port=1883):
        if FakePahoClient.connectErrors:
            raise FakePahoClient.connectErrors.pop(0)

    def loop_start(self):
        # As in paho, the callback is called by another thread
        thread = threading.Thread(target=self.on_connect, args=(self, None, {}, 0))
        thread.daemon = True
        thread.start()

    def loop_stop(self):
        self.loopStopped = True

    def disconnect(self):
        self.disconnected = True

    def loseConnection(self):
        """Simulates a connection loss, noticed by the network thread of paho."""
        thread = threading.Thread(target=self.on_disconnect, args=(self, None, 1))
        thread.daemon = True
        thread.start()


class ReconnectTestCase(unittest.TestCase):

    def setUp(self):
        FakePahoClient.reset()
        for patcher in (mock.patch.object(mqtt_helpers.mqtt, 'Client', FakePahoClient),
                        mock.patch.object(mqtt_helpers, 'time', FakeTime),
                        mock.patch.object(mqtt_helpers.traceback, 'print_exc')):
            patcher.start()
            self.addCleanup(patcher.stop)

        self.options = mqtt_helpers.MqttConnectOptions()
        self.releaseThreads = threading.Event()
        self.addCleanup(self.releaseThreads.set)

    def canBeLockedByOtherThread(self, client):
        """Tells if another thread can take the lock which protects the paho client."""
        result = []

        def tryLock():
            locked = client._clientLock.acquire(timeout=0.2)
            if locked:
                client._clientLock.release()
            result.append(locked)

        thread = threading.Thread(target=tryLock)
        thread.start()
        thread.join()
        return result[0]

    def createReconnectClient(self):
        self.connectedCalls = []
        client = mqtt_helpers.MqttReconnectClient('localhost', clientId='test-', options=self.options)
        client._retryInterval = 0.02
        client.setOnConnectedCallback(lambda: self.connectedCalls.append(1))
        self.addCleanup(setattr, client, '_autoReconnect', False)
        return client

    def waitUntilConnected(self, client, count):
        """Waits for the given number of connected callbacks and for the end of the connection thread."""
        return waitFor(lambda: len(self.connectedCalls) >= count and not client.thread.is_alive())

    def occupyThreadIds(self):
        """Starts threads that stay alive, so that the ID of a finished thread is not used again.

        The owner of an RLock is identified by its thread ID. A new thread with the ID of the
        finished one could take a lock that was never released.
        """
        for _ in range(20):
            thread = threading.Thread(target=self.releaseThreads.wait, args=(30,))
            thread.daemon = True
            thread.start()


class TestConnection(ReconnectTestCase):
    """Behaviour without failed connection attempts."""

    def test_connects(self):
        client = mqtt_helpers.MqttAsyncClient('localhost')
        client.connect(self.options)

        self.assertTrue(waitFor(client.isConnected))
        self.assertTrue(self.canBeLockedByOtherThread(client))

    def test_disconnectRemovesTheClient(self):
        client = mqtt_helpers.MqttAsyncClient('localhost')
        client.connect(self.options)
        self.assertTrue(waitFor(client.isConnected))
        client.disconnect()

        paho = FakePahoClient.instances[0]
        self.assertTrue(paho.disconnected)
        self.assertTrue(paho.loopStopped)
        self.assertIsNone(paho.on_disconnect)
        self.assertFalse(client.isConnected())
        self.assertTrue(self.canBeLockedByOtherThread(client))

    def test_silentDisconnectOnlyStopsTheLoop(self):
        client = mqtt_helpers.MqttAsyncClient('localhost')
        client.connect(self.options)
        client.disconnect(force_client_disconnect=False)

        self.assertFalse(FakePahoClient.instances[0].disconnected)
        self.assertTrue(FakePahoClient.instances[0].loopStopped)

    def test_errorsOfConnectAreRaised(self):
        FakePahoClient.connectErrors = [OSError('Network is unreachable')]
        client = mqtt_helpers.MqttAsyncClient('localhost')

        self.assertRaises(OSError, client.connect, self.options)
        self.assertFalse(client.isConnected())

    def test_retriesUntilConnected(self):
        FakePahoClient.connectErrors = [OSError('Network is unreachable') for _ in range(3)]
        client = self.createReconnectClient()
        client.start()

        self.assertTrue(self.waitUntilConnected(client, 1))
        self.assertTrue(client.isConnected())
        self.assertEqual(len(FakePahoClient.instances), 4)

    def test_reconnectsAfterConnectionLoss(self):
        client = self.createReconnectClient()
        client.start()
        self.assertTrue(self.waitUntilConnected(client, 1))

        self.occupyThreadIds()
        FakePahoClient.instances[-1].loseConnection()

        self.assertTrue(self.waitUntilConnected(client, 2))
        self.assertTrue(client.isConnected())


class TestLockIsReleasedAfterErrors(ReconnectTestCase):
    """An exception must not leave the client locked. Otherwise the next reconnection waits forever."""

    def test_connectFails(self):
        FakePahoClient.connectErrors = [OSError('Network is unreachable')]
        client = mqtt_helpers.MqttAsyncClient('localhost')
        self.assertRaises(OSError, client.connect, self.options)

        self.assertTrue(self.canBeLockedByOtherThread(client))

    def test_creationOfTheClientFails(self):
        client = mqtt_helpers.MqttAsyncClient('localhost')
        with mock.patch.object(mqtt_helpers.mqtt, 'Client', side_effect=ValueError('Invalid client')):
            self.assertRaises(ValueError, client.connect, self.options)

        self.assertTrue(self.canBeLockedByOtherThread(client))

    def test_disconnectFails(self):
        client = mqtt_helpers.MqttAsyncClient('localhost')
        client.connect(self.options)
        with mock.patch.object(FakePahoClient, 'disconnect', side_effect=OSError('Broken pipe')):
            self.assertRaises(OSError, client.disconnect)

        self.assertTrue(self.canBeLockedByOtherThread(client))

    def test_reconnectsAfterFailedAttemptsAndConnectionLoss(self):
        FakePahoClient.connectErrors = [OSError('Network is unreachable') for _ in range(3)]
        client = self.createReconnectClient()
        client.start()
        self.assertTrue(self.waitUntilConnected(client, 1))

        # Repeat it: Each reconnection has failed attempts too
        for count in (2, 3):
            self.occupyThreadIds()
            FakePahoClient.connectErrors = [OSError('Network is unreachable') for _ in range(3)]
            FakePahoClient.instances[-1].loseConnection()

            self.assertTrue(self.waitUntilConnected(client, count),
                            'Connection thread hangs: connected callback was not called again')
            self.assertTrue(client.isConnected())


if __name__ == '__main__':
    logging.basicConfig(format='%(asctime)s.%(msecs)03d - %(name)s - %(levelname)s - %(message)s',
                        datefmt='%Y-%m-%d %H:%M:%S',
                        level=logging.INFO)
    unittest.main()
