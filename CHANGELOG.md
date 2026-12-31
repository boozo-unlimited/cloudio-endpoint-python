# Changelog

## 0.2.11+gadmo.5 - (2026-12-31)
### Fixed bugs:
- Changing an attribute no longer blocks while stored messages are sent: a separate thread sends them after a
  reconnection, each message once and the oldest first
- `MemoryPersistence` can be used by several threads
- `MqttDefaultFilePersistence` works with Python 3 and never returns half-written messages
### Other changes:
- One log line at the start and at the end of sending stored messages, instead of one line for each message

## 0.2.11+gadmo.4 - (2026-12-30)
### Fixed bugs:
- Attributes are found again with Python 3.13: the new internal class field `__firstlineno__` was
  taken for an attribute (`AssertionError: Wrong type`)
- Reconnecting works with Python 3.9 and later: `Thread.isAlive()` was removed there, `is_alive()` is used now

## 0.2.11+gadmo.3 - (2026-12-30)
### Fixed bugs:
- Fixed a deadlock in `MqttReconnectClient`: after a failed connection attempt, the client did not
  subscribe again after the next connection loss

## 0.2.11+gadmo.2 - (2026-12-20)
### Implemented enhancements:
- Info log line for each `@set` request (topic and payload) and each answered `@get` request
  (topic, `@current` topic and value)

## 0.2.11+gadmo.1 - (2026-12-20)
Fork of 0.2.11 for the gadmo-cloudio-gateway (Python 3.5). Not published on PyPI.
### Implemented enhancements:
- `@get` requests: the endpoint answers with the current value of the attribute on
  `@current/<replyTo>/<attribute uuid>`, only to the requester (see README)
### Fixed bugs:
- Logging of exceptions in `CloudioEndpoint` no longer fails on Python 3 (`exception.message`)
### Other changes:
- Debug log messages in `MqttReconnectClient` (disconnect and reconnect thread), as deployed on the gateway

## 0.2.11 - (2018-12-30)
### Fixed bugs:
- Improved reconnection procedure. Related to issue [#16](https://github.com/cloudio-project/cloudio-endpoint-python/issues/16)

## 0.2.10 - (2018-12-22)
### Fixed bugs:
- Better fix for issue [#16](https://github.com/cloudio-project/cloudio-endpoint-python/issues/16)

## 0.2.9 - (2018-12-20)
### Fixed bugs:
- Fixed issue [#16](https://github.com/cloudio-project/cloudio-endpoint-python/issues/16)
### Other changes:
- Allowing again to provide username (with/without password) even if 
  client certificate is provided

## 0.2.8 - (2018-11-27)
### Fixed bugs:
- PersistenceDataStore now working in Python 3

## 0.2.7 - (2018-10-29)
### Implemented enhancements:
- Moved version string into _endpoint_ package
### Fixed bugs:
- In case client certificate is provided, username and password are no more needed
- @set actions now also working in Python 3

## 0.2.6 - (2018-10-02)
### Implemented enhancements:
- Logging now version info at startup

## 0.2.5 - (2018-03-20)
### Fixed bugs:
- Updated MqttAsyncClient's `disconnect()` method. Added `force_client_disconnect` parameter

## 0.2.4 - (2018-03-12)
### Fixed bugs:
- Forcing to close MQTT client connection in case there is a problem during connection time    

## 0.2.3 - (2018-02-26)
### Fixed bugs:
- Now continuing to connect to cloud.iO even on error 

## 0.2.2 - (2018-02-25)
### Fixed bugs:
- Fixed problems with str und byte representations 
 
## 0.2.1 - (2018-02-19)
### Implemented enhancements:
- Improved Python 3 compatibility
### Fixed bugs:
- Fixed bug in client's `publish()` method when connection was not 
  already established

## 0.2.0 - (2018-02-12)
### Implemented enhancements:
- Added InvalidCloudioAttributeTypeException class
- Optimized publish message algorithm
### Fixed bugs:
- Type of CloudioAttribute value is now consistent over lifetime 

## 0.1.1 - (2018-02-02)
### Fixed bugs:
- Correctly implemented **@online** message