#!/usr/bin/env python
# -*- coding: utf-8 -*-

import sys
import json
import time
import logging
import unittest
from unittest import mock

from cloudio.endpoint import CloudioEndpoint
from cloudio.cloudio_runtime_node import CloudioRuntimeNode
from cloudio.cloudio_runtime_object import CloudioRuntimeObject
from cloudio.properties_endpoint_configuration import PropertiesEndpointConfiguration

# The module (not the class) in which CloudioEndpoint looks up the MQTT client
endpointModule = sys.modules[CloudioEndpoint.__module__]

ENDPOINT_NAME = u'test-vacuum-cleaner'
ATTRIBUTE_UUID = ENDPOINT_NAME + u'/nodes/VacuumCleaner/objects/Status/attributes/operatingMode'
GET_TOPIC = u'@get/' + ATTRIBUTE_UUID


class FakeMqttClient(object):
    """Replaces mqtt.MqttReconnectClient: records subscriptions and publishes, never connects.
    """
    MQTT_ERR_SUCCESS = 0

    def __init__(self, host, clientId='', clean_session=True, options=None):
        self.subscriptions = []
        self.published = []
        self.subscribeResult = self.MQTT_ERR_SUCCESS

    def setOnConnectedCallback(self, callback):
        pass

    def setOnMessageCallback(self, callback):
        pass

    def start(self):
        pass

    def stop(self):
        pass

    def isConnected(self):
        return True

    def subscribe(self, topic, qos=0):
        self.subscriptions.append((topic, qos))
        return self.subscribeResult, 1

    def publish(self, topic, payload, qos=0, retain=False):
        self.published.append((topic, payload, qos, retain))
        return True


class FakeMessage(object):
    def __init__(self, topic, payload):
        self.topic = topic
        self.payload = payload.encode('utf-8')


class TestCloudioGetAction(unittest.TestCase):
    """Tests the @get action: the answer is published to @current/<replyTo>/<attribute uuid>.
    """

    def setUp(self):
        configuration = PropertiesEndpointConfiguration({
            u'ch.hevs.cloudio.endpoint.hostUri': u'localhost',
            u'ch.hevs.cloudio.endpoint.persistence': u'none',
        })
        with mock.patch.object(endpointModule.mqtt, 'MqttReconnectClient', FakeMqttClient):
            self.endpoint = CloudioEndpoint(ENDPOINT_NAME, configuration)

        node = CloudioRuntimeNode()
        node.declareImplementedInterface(u'NodeInterface')
        status = CloudioRuntimeObject()
        node.addObject(u'Status', status)
        status.addAttribute(u'operatingMode', int, u'Measure')
        self.endpoint.addNode(u'VacuumCleaner', node)

        self.attribute = node.findAttribute([u'operatingMode', u'attributes', u'Status', u'objects'])
        self.attribute.setValue(3)

        # Online from here on (_onConnected() would wait 4 seconds)
        self.endpoint._endPointIsReady = True
        self.client = self.endpoint._client
        self.client.published = []

    def _get(self, payload, topic=GET_TOPIC):
        self.endpoint._onMessageArrived(None, None, FakeMessage(topic, payload))
        return self.client.published

    def test_answersOnlyTheRequester(self):
        published = self._get(json.dumps({u'replyTo': u'phone-a', u'correlationId': u'42'}))

        self.assertEqual(len(published), 1)
        topic, payload, qos, retain = published[0]
        self.assertEqual(topic, u'@current/phone-a/' + ATTRIBUTE_UUID)
        self.assertEqual(qos, 1)
        self.assertFalse(retain)

        answer = json.loads(payload)
        self.assertEqual(answer[u'value'], 3)
        self.assertEqual(answer[u'type'], u'Integer')
        self.assertEqual(answer[u'correlationId'], u'42')

    def test_differentRequestersGetTheirOwnTopic(self):
        self._get(json.dumps({u'replyTo': u'phone-a'}))
        self._get(json.dumps({u'replyTo': u'phone-b'}))

        topics = [p[0] for p in self.client.published]
        self.assertEqual(topics, [u'@current/phone-a/' + ATTRIBUTE_UUID,
                                  u'@current/phone-b/' + ATTRIBUTE_UUID])

    def test_answerHasSamePayloadAsUpdate(self):
        published = self._get(json.dumps({u'replyTo': u'phone-a', u'correlationId': u'1'}))

        answer = json.loads(published[0][1])
        del answer[u'correlationId']
        update = json.loads(self.endpoint.messageFormat.serializeAttribute(self.attribute))
        self.assertEqual(answer, update)

    def test_noCorrelationIdWhenNotRequested(self):
        published = self._get(json.dumps({u'replyTo': u'phone-a'}))

        self.assertEqual(len(published), 1)
        self.assertNotIn(u'correlationId', json.loads(published[0][1]))

    def test_invalidReplyToIsNotAnswered(self):
        for request in ({},
                        {u'replyTo': u''},
                        {u'replyTo': None},
                        {u'replyTo': 42},
                        {u'replyTo': u'a/b'},
                        {u'replyTo': u'+'},
                        {u'replyTo': u'#'},
                        {u'replyTo': u'x' * (CloudioEndpoint.MAX_REPLY_TO_LENGTH + 1)}):
            self.assertEqual(self._get(json.dumps(request)), [], request)

    def test_maxLengthReplyToIsAnswered(self):
        replyTo = u'x' * CloudioEndpoint.MAX_REPLY_TO_LENGTH
        published = self._get(json.dumps({u'replyTo': replyTo}))

        self.assertEqual(published[0][0], u'@current/' + replyTo + u'/' + ATTRIBUTE_UUID)

    def test_invalidPayloadIsNotAnswered(self):
        for payload in (u'{not json', u'["replyTo"]', u'not json', u''):
            self.assertEqual(self._get(payload), [], payload)

    def test_unknownNodeOrAttributeIsNotAnswered(self):
        request = json.dumps({u'replyTo': u'phone-a'})
        for topic in (u'@get/' + ENDPOINT_NAME + u'/nodes/Unknown/objects/Status/attributes/operatingMode',
                      u'@get/' + ENDPOINT_NAME + u'/nodes/VacuumCleaner/objects/Status/attributes/unknown',
                      u'@get/' + ENDPOINT_NAME + u'/nodes/VacuumCleaner/objects/Unknown/attributes/operatingMode',
                      u'@get/other-endpoint/nodes/VacuumCleaner/objects/Status/attributes/operatingMode',
                      u'@get/' + ENDPOINT_NAME):
            self.assertEqual(self._get(request, topic), [], topic)

    def test_notAnsweredWhenOffline(self):
        self.endpoint._endPointIsReady = False

        self.assertEqual(self._get(json.dumps({u'replyTo': u'phone-a'})), [])

    def test_setStillWorks(self):
        self.endpoint._onMessageArrived(None, None, FakeMessage(u'@set/' + ATTRIBUTE_UUID,
                                                                json.dumps({u'value': 7, u'timestamp': time.time() + 10})))

        self.assertEqual(self.attribute.getValue(), 7)

    def test_subscribesToSetAndGet(self):
        self.assertTrue(self.endpoint.subscribeToSetCommands())

        self.assertEqual(self.client.subscriptions, [(u'@set/' + ENDPOINT_NAME + u'/#', 1),
                                                     (u'@get/' + ENDPOINT_NAME + u'/#', 1)])

    def test_subscribeFailureIsReported(self):
        self.client.subscribeResult = 1

        self.assertFalse(self.endpoint.subscribeToSetCommands())


if __name__ == '__main__':
    logging.basicConfig(format='%(asctime)s.%(msecs)03d - %(name)s - %(levelname)s - %(message)s',
                        datefmt='%Y-%m-%d %H:%M:%S',
                        level=logging.INFO)
    unittest.main()
