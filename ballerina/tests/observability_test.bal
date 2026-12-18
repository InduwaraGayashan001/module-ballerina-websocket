// Copyright (c) 2026, WSO2 LLC. (https://www.wso2.com).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/constraint;
import ballerina/lang.runtime;
import ballerina/observe;
import ballerina/observe.mockextension;
import ballerina/test;

// Observability is turned on for every test in tests/Config.toml. These tests run their own listener on a port no
// other test uses, so the event_* series and the spans they check are their own.

const int OBS_PORT = 22200;
const string OBS_GROUP = "observability";
// Tests that read the mock tracer's spans. The mock tracer cannot return spans in a GraalVM native image, so the
// build leaves this group out of GraalVM test runs.
const string OBS_SPAN_GROUP = "observability-spans";

const string OBS_ECHO_TEMPLATE = "/obsEcho/*";
const string OBS_TYPED_TEMPLATE = "/obsTyped";
const string OBS_SILENT_TEMPLATE = "/obsSilent";
const string OBS_PROXY_TEMPLATE = "/obsProxy";

listener Listener obsListener = new (OBS_PORT);

type ObsOrder record {|
    string id;
    @constraint:Int {minValue: 1}
    int qty;
|};

service /obsEcho on obsListener {
    resource function get [string room]() returns Service|UpgradeError {
        return new ObsEchoService(room);
    }
}

// Text is echoed by returning it and binary by writing it with the caller. A ping is answered with a text message,
// which the sync client reads like any other, rather than with a pong.
isolated service class ObsEchoService {
    *Service;
    private final string room;

    isolated function init(string room) {
        self.room = room;
    }

    remote isolated function onTextMessage(string text) returns string {
        return self.room + ":" + text;
    }

    remote isolated function onBinaryMessage(Caller caller, byte[] data) returns Error? {
        check caller->writeBinaryMessage(data);
    }

    remote isolated function onPing(Caller caller, byte[] data) returns Error? {
        check caller->writeTextMessage(string `ping:${data.length()}`);
    }
}

service /obsTyped on obsListener {
    resource function get .() returns Service|UpgradeError {
        return new ObsTypedService();
    }
}

// Binds the payload to a constrained record; a payload that cannot be bound or validated reaches onError, which tells
// the client
isolated service class ObsTypedService {
    *Service;

    remote isolated function onTextMessage(ObsOrder 'order) returns string {
        return "text:" + 'order.id;
    }

    remote isolated function onBinaryMessage(ObsOrder 'order) returns string {
        return "binary:" + 'order.id;
    }

    remote isolated function onError(Caller caller, error err) returns Error? {
        check caller->writeTextMessage("error:" + err.message());
    }
}

service /obsSilent on obsListener {
    resource function get .() returns Service|UpgradeError {
        return new ObsSilentService();
    }
}

// No handler for text or binary messages
isolated service class ObsSilentService {
    *Service;
}

service /obsProxy on obsListener {
    resource function get .() returns Service|UpgradeError {
        return new ObsProxyService();
    }
}

// Forwards each message to the echo service on a connection it opens in its handler, so a client runs inside a
// handler span
isolated service class ObsProxyService {
    *Service;

    remote isolated function onTextMessage(string text) returns string|Error {
        Client backend = check new (string `ws://localhost:${OBS_PORT}/obsEcho/proxied`);
        check backend->writeTextMessage(text);
        string reply = check backend->readTextMessage();
        check backend->close();
        return reply;
    }
}

// The tag keys of each event_* metric, from the observability design
final readonly & map<string[]> OBS_ALLOWED_TAG_KEYS = {
    "event_total": ["module", "protocol", "type", "server.address", "server.port", "destination.template",
        "destination.kind", "consumer.group", "destination.partition", "event.stage", "event.outcome",
        "event.outcome_reason", "handler.name", "event.type", "event.backfill"],
    "event_bytes_transferred_total": ["module", "protocol", "type", "server.address", "server.port",
        "destination.template", "destination.kind", "direction"],
    "event_databinding_duration_seconds": ["module", "protocol", "type", "server.address", "server.port",
        "destination.template", "destination.kind", "handler.name", "error.type"],
    "event_links_active": ["module", "protocol", "type", "server.address", "server.port", "destination.template",
        "link.kind"]
};

// Tags whose values are unbounded: spans only
final readonly & string[] OBS_EVENT_SCOPED_TAGS = ["event.size", "destination.name"];

function obsMetricValue(string name, map<string> tags) returns float {
    float total = 0;
    foreach observe:Metric metric in observe:getAllMetrics() {
        if metric.name != name || !obsHasTags(metric.tags, tags) {
            continue;
        }
        int|float value = metric.value;
        total += value is int ? <float>value : value;
    }
    return total;
}

function obsHasMetric(string name, map<string> tags) returns boolean =>
    observe:getAllMetrics().some(metric => metric.name == name && obsHasTags(metric.tags, tags));

function obsHasTags(map<string> actual, map<string> expected) returns boolean {
    foreach [string, string] [key, value] in expected.entries() {
        if actual[key] != value {
            return false;
        }
    }
    return true;
}

// The tags of one series of a client of the listener, or of the listener itself for a destination template
function obsTags(string 'type, string destination, map<string> tags = {}) returns map<string> {
    map<string> all = {
        "module": "websocket",
        "protocol": "websocket",
        "type": 'type,
        "server.port": OBS_PORT.toString(),
        "destination.template": destination,
        "destination.kind": "endpoint"
    };
    if 'type == "client" {
        all["server.address"] = "localhost";
    }
    foreach [string, string] [key, value] in tags.entries() {
        all[key] = value;
    }
    return all;
}

function obsEventCount(string 'type, string destination, string stage, string outcome, string handlerName,
        string reason = "none") returns int =>
    <int>obsMetricValue("event_total", obsTags('type, destination, {
        "event.stage": stage,
        "event.outcome": outcome,
        "event.outcome_reason": reason,
        "handler.name": handlerName,
        "consumer.group": "none",
        "destination.partition": "none",
        "event.type": "message",
        "event.backfill": "none"
    }));

function obsBytes(string 'type, string destination, string direction) returns int =>
    <int>obsMetricValue("event_bytes_transferred_total", obsTags('type, destination, {"direction": direction}));

function obsLinksActive(string 'type) returns float {
    map<string> tags = {
        "module": "websocket",
        "protocol": "websocket",
        "type": 'type,
        "server.port": OBS_PORT.toString(),
        "destination.template": "none",
        "link.kind": "connection"
    };
    if 'type == "client" {
        tags["server.address"] = "localhost";
    }
    return obsMetricValue("event_links_active", tags);
}

// Polls the condition every 100 ms for up to the given number of seconds
function obsWaitUntil(function () returns boolean condition, decimal timeoutSeconds = 30) returns boolean {
    int attempts = <int>(timeoutSeconds * 10);
    foreach int i in 0 ..< attempts {
        if condition() {
            return true;
        }
        runtime:sleep(0.1);
    }
    return condition();
}

// Actions cannot be used in expressions, so the tests read through these
function obsReadText(Client wsClient) returns string|Error {
    return wsClient->readTextMessage();
}

function obsReadBinary(Client wsClient) returns byte[]|Error {
    return wsClient->readBinaryMessage();
}

// onError of the typed service answers with the error
function obsAssertError(string reply) {
    test:assertTrue(reply.startsWith("error:"), "not an error reply: " + reply);
}

float obsClientLinksBefore = 0;
float obsListenerLinksBefore = 0;

@test:Config {groups: [OBS_GROUP]}
function testObservedEchoConnection() returns error? {
    obsClientLinksBefore = obsLinksActive("client");
    obsListenerLinksBefore = obsLinksActive("listener");

    Client wsClient = check new (string `ws://localhost:${OBS_PORT}/obsEcho/lobby`);
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore + 1.0, "the client link is not up");
    test:assertTrue(obsWaitUntil(() => obsLinksActive("listener") == obsListenerLinksBefore + 1.0),
            "the listener link is not up");

    check wsClient->writeTextMessage("héllo");
    test:assertEquals(check obsReadText(wsClient), "lobby:héllo");

    byte[] payload = [1, 2, 3, 4, 5, 6, 7];
    check wsClient->writeBinaryMessage(payload);
    test:assertEquals(check obsReadBinary(wsClient), payload);

    // The server answers a ping with a text message; the client sends an unsolicited pong too
    check wsClient->ping([9, 9]);
    test:assertEquals(check obsReadText(wsClient), "ping:2");
    check wsClient->pong([8]);

    // A text message that is not an order cannot be bound to one on the client
    check wsClient->writeTextMessage("plain");
    ObsOrder|Error notAnOrder = wsClient->readMessage();
    test:assertTrue(notAnOrder is Error, "a plain text message was bound to a record");

    check wsClient->close();
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore, "the client link is still up after close");
    test:assertTrue(obsWaitUntil(() => obsLinksActive("listener") == obsListenerLinksBefore),
            "the listener link is still up after close");
}

@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedEchoConnection]}
function testObservedEchoEvents() {
    // The client published two text messages and one binary message, and received three text messages (one could not
    // be bound) and one binary message
    test:assertEquals(obsEventCount("client", "/obsEcho/lobby", "published", "success", "none"), 3);
    test:assertEquals(obsEventCount("client", "/obsEcho/lobby", "received", "success", "none"), 3);
    test:assertEquals(obsEventCount("client", "/obsEcho/lobby", "received", "skipped", "none",
            "validation_failed"), 1);
    // "héllo" is 6 bytes in UTF-8, "plain" 5 and the binary message 7
    test:assertEquals(obsBytes("client", "/obsEcho/lobby", "outbound"), 6 + 5 + 7);
    // "lobby:héllo" is 12 bytes, "lobby:plain" 11, "ping:2" 6 and the binary message 7
    test:assertEquals(obsBytes("client", "/obsEcho/lobby", "inbound"), 12 + 11 + 6 + 7);

    // The listener received what the client published, and published what the client received
    test:assertEquals(obsEventCount("listener", OBS_ECHO_TEMPLATE, "received", "success", "onTextMessage"), 2);
    test:assertEquals(obsEventCount("listener", OBS_ECHO_TEMPLATE, "received", "success", "onBinaryMessage"), 1);
    test:assertTrue(obsEventCount("listener", OBS_ECHO_TEMPLATE, "published", "success", "none") >= 4);
    test:assertTrue(obsBytes("listener", OBS_ECHO_TEMPLATE, "inbound") >= 6 + 5 + 7);
    test:assertTrue(obsBytes("listener", OBS_ECHO_TEMPLATE, "outbound") >= 12 + 11 + 6 + 7);

    // Each bound message is timed, with no error
    foreach string handlerName in ["onTextMessage", "onBinaryMessage"] {
        test:assertTrue(obsHasMetric("event_databinding_duration_seconds",
                obsTags("listener", OBS_ECHO_TEMPLATE, {"handler.name": handlerName, "error.type": "none"})),
                "no databinding sample of " + handlerName);
    }
    test:assertTrue(obsHasMetric("event_databinding_duration_seconds",
            obsTags("client", "/obsEcho/lobby", {"handler.name": "none", "error.type": "none"})));
    test:assertTrue(observe:getAllMetrics().some(metric => metric.name == "event_databinding_duration_seconds"
            && obsHasTags(metric.tags, obsTags("client", "/obsEcho/lobby", {"handler.name": "none"}))
            && metric.tags["error.type"] != "none"), "no databinding sample with the error type on the client");
}

@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedEchoEvents]}
function testObservedBindingFailures() returns error? {
    Client wsClient = check new (string `ws://localhost:${OBS_PORT}/obsTyped`);

    check wsClient->writeTextMessage({id: "t1", qty: 2}.toJsonString());
    test:assertEquals(check obsReadText(wsClient), "text:t1");
    check wsClient->writeTextMessage("not json");
    obsAssertError(check obsReadText(wsClient));
    check wsClient->writeTextMessage({id: "t2", qty: 0}.toJsonString());
    obsAssertError(check obsReadText(wsClient));

    check wsClient->writeBinaryMessage({id: "b1", qty: 3}.toJsonString().toBytes());
    test:assertEquals(check obsReadText(wsClient), "binary:b1");
    check wsClient->writeBinaryMessage("{".toBytes());
    obsAssertError(check obsReadText(wsClient));
    check wsClient->writeBinaryMessage({id: "b2", qty: -1}.toJsonString().toBytes());
    obsAssertError(check obsReadText(wsClient));
    check wsClient->close();

    foreach string handlerName in ["onTextMessage", "onBinaryMessage"] {
        test:assertEquals(obsEventCount("listener", OBS_TYPED_TEMPLATE, "received", "success", handlerName), 1);
        // A payload that cannot be bound and one that fails validation are both skipped
        test:assertEquals(obsEventCount("listener", OBS_TYPED_TEMPLATE, "received", "skipped", handlerName,
                "validation_failed"), 2);
        test:assertTrue(obsHasMetric("event_databinding_duration_seconds", obsTags("listener", OBS_TYPED_TEMPLATE,
                {"handler.name": handlerName, "error.type": "none"})));
        test:assertTrue(obsHasMetric("event_databinding_duration_seconds", obsTags("listener", OBS_TYPED_TEMPLATE,
                {"handler.name": handlerName, "error.type": "PayloadValidationError"})),
                "no databinding sample with the validation error of " + handlerName);
    }
    test:assertTrue(obsWaitUntil(() => obsLinksActive("listener") == obsListenerLinksBefore));
}

@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedBindingFailures]}
function testObservedMessagesWithoutHandler() returns error? {
    // Frames of four bytes, so the binary message arrives in three fragments
    Client wsClient = check new (string `ws://localhost:${OBS_PORT}/obsSilent`, maxFrameSize = 4);
    check wsClient->writeTextMessage("ignored");
    check wsClient->writeBinaryMessage([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    check wsClient->writeTextMessage("ignored too");

    test:assertTrue(obsWaitUntil(() => obsEventCount("listener", OBS_SILENT_TEMPLATE, "received", "skipped", "none",
            "no_handler_matched") == 3), "the messages without a handler were not counted");
    // The fragments of the binary message are counted once, with the bytes of all of them
    test:assertEquals(obsBytes("listener", OBS_SILENT_TEMPLATE, "inbound"), 7 + 10 + 11);
    test:assertEquals(obsEventCount("listener", OBS_SILENT_TEMPLATE, "received", "success", "none"), 0);
    check wsClient->close();
    test:assertTrue(obsWaitUntil(() => obsLinksActive("listener") == obsListenerLinksBefore));
}

@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedMessagesWithoutHandler]}
function testObservedPublishFailure() returns error? {
    float clientLinksBefore = obsLinksActive("client");
    Client wsClient = check new (string `ws://localhost:${OBS_PORT}/obsEcho/closed`);
    check wsClient->close();
    test:assertEquals(obsLinksActive("client"), clientLinksBefore);

    Error? textResult = wsClient->writeTextMessage("too late");
    test:assertTrue(textResult is Error, "a message was written to a closed connection");
    Error? binaryResult = wsClient->writeBinaryMessage([1]);
    test:assertTrue(binaryResult is Error, "a message was written to a closed connection");
    test:assertEquals(obsEventCount("client", "/obsEcho/closed", "published", "failure", "none"), 2);
    test:assertEquals(obsEventCount("client", "/obsEcho/closed", "published", "success", "none"), 0);
    // Bytes are counted only for messages that were sent
    test:assertEquals(obsBytes("client", "/obsEcho/closed", "outbound"), 0);
    // A second close does not take the link below zero
    Error? secondClose = wsClient->close();
    test:assertEquals(obsLinksActive("client"), clientLinksBefore,
            secondClose is Error ? secondClose.message() : "closed twice");
}

@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedPublishFailure]}
function testObservedClientThatCannotConnect() {
    // Nothing listens on this port: the client's link series is registered and stays at zero
    Client|Error wsClient = new ("ws://localhost:22201/obsNowhere");
    test:assertTrue(wsClient is Error);
    test:assertTrue(obsHasMetric("event_links_active", {
        "type": "client",
        "server.address": "localhost",
        "server.port": "22201",
        "link.kind": "connection"
    }), "the link series of a client that cannot connect is not registered");
    test:assertEquals(obsMetricValue("event_links_active", {"type": "client", "server.port": "22201"}), 0.0);
}

@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedClientThatCannotConnect]}
function testObservedProxiedConnection() returns error? {
    // The upgrade request carries a trace context, which the connection's handlers continue
    Client wsClient = check new (string `ws://localhost:${OBS_PORT}/obsProxy`,
        customHeaders = {"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"});
    check wsClient->writeTextMessage("via proxy");
    test:assertEquals(check obsReadText(wsClient), "proxied:via proxy");
    check wsClient->close();
    test:assertTrue(obsWaitUntil(() => obsLinksActive("listener") == obsListenerLinksBefore),
            "the listener links are still up after the proxied connection closed");
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore, "the client links are still up");
    test:assertEquals(obsEventCount("client", "/obsEcho/proxied", "published", "success", "none"), 1);
    test:assertEquals(obsEventCount("client", "/obsEcho/proxied", "received", "success", "none"), 1);
}

// Every event_* series of these tests carries exactly the tag keys of its metric, and no event-scoped tag
@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedProxiedConnection]}
function testObservedMetricsCarryOnlyDesignTags() {
    int checked = 0;
    foreach observe:Metric metric in observe:getAllMetrics() {
        string[]? allowed = OBS_ALLOWED_TAG_KEYS[metric.name];
        if allowed is () || metric.tags["module"] != "websocket" || metric.tags["server.port"] != OBS_PORT.toString() {
            continue;
        }
        checked += 1;
        test:assertEquals(metric.tags.keys().sort(), allowed.sort(), "the tag keys of " + metric.name);
        foreach string key in OBS_EVENT_SCOPED_TAGS {
            test:assertFalse(metric.tags.hasKey(key), string `${metric.name} carries ${key}`);
        }
        if metric.tags["type"] == "listener" {
            string address = metric.tags["server.address"] ?: "";
            test:assertTrue(address == "127.0.0.1" || address == "0:0:0:0:0:0:0:1",
                    "the listener address is " + address);
        }
    }
    test:assertTrue(checked > 10, "too few event_* series were found");
}

// A metric that cannot be reported does not break the connection. Each of these series of the client is taken first
// by a metric of another kind, so the registry refuses to report it.
@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedMetricsCarryOnlyDesignTags]}
function testObservedConnectionWhoseMetricsCannotBeReported() returns error? {
    string destination = "/obsEcho/unreported";
    observe:Gauge published = new ("event_total", tags = obsTags("client", destination, {
        "event.stage": "published",
        "event.outcome": "success",
        "event.outcome_reason": "none",
        "handler.name": "none",
        "consumer.group": "none",
        "destination.partition": "none",
        "event.type": "message",
        "event.backfill": "none"
    }), statisticConfig = []);
    check published.register();
    observe:Gauge outbound = new ("event_bytes_transferred_total",
        tags = obsTags("client", destination, {"direction": "outbound"}), statisticConfig = []);
    check outbound.register();
    observe:Counter binding = new ("event_databinding_duration_seconds",
        tags = obsTags("client", destination, {"handler.name": "none", "error.type": "none"}));
    check binding.register();

    Client wsClient = check new (string `ws://localhost:${OBS_PORT}${destination}`);
    check wsClient->writeTextMessage("still sent");
    test:assertEquals(check obsReadText(wsClient), "unreported:still sent");
    check wsClient->close();

    // The metrics in the way are left as they were, and the series that do not clash are reported
    test:assertEquals(published.getValue(), 0.0);
    test:assertEquals(outbound.getValue(), 0.0);
    test:assertEquals(binding.getValue(), 0);
    test:assertEquals(obsEventCount("client", destination, "received", "success", "none"), 1);
    test:assertEquals(obsBytes("client", destination, "inbound"), "unreported:still sent".length());

    // The link series of a client that cannot connect is taken too: the client still fails with a connection error
    observe:Counter links = new ("event_links_active", tags = {
        "module": "websocket",
        "protocol": "websocket",
        "type": "client",
        "server.address": "localhost",
        "server.port": "22202",
        "destination.template": "none",
        "link.kind": "connection"
    });
    check links.register();
    Client|Error unreachable = new ("ws://localhost:22202/obsNowhere");
    test:assertTrue(unreachable is Error, "a client connected to a port nothing listens on");
    test:assertEquals(links.getValue(), 0);
}

// The runtime's own metrics of the handler runs carry the listener's tags, and keep their existing protocol tag
@test:Config {groups: [OBS_GROUP], dependsOn: [testObservedProxiedConnection]}
function testObservedRuntimeMetricsCarryListenerTags() {
    test:assertTrue(observe:getAllMetrics().some(metric => metric.name == "requests_total"
            && metric.tags["src.function.name"] == "onTextMessage"
            && obsHasTags(metric.tags, {
                "module": "websocket",
                "protocol": "ws",
                "type": "listener",
                "destination.template": OBS_ECHO_TEMPLATE
            })), "no requests_total series of onTextMessage with the listener's tags");
}

// The mock tracer keeps the spans per service name, so the spans of these tests are found among the names the
// runtime uses: the default name for calls made outside a service, the services' paths and the generated names
function obsSpans() returns mockextension:Span[] {
    string[] serviceNames = ["Ballerina", OBS_ECHO_TEMPLATE, "/obsEcho", OBS_TYPED_TEMPLATE, OBS_SILENT_TEMPLATE,
        OBS_PROXY_TEMPLATE, "ObsEchoService", "ObsTypedService", "ObsProxyService"];
    foreach int i in 0 ..< 300 {
        serviceNames.push(string `ballerina_websocket_svc_${i}`);
    }
    mockextension:Span[] spans = [];
    foreach string serviceName in serviceNames {
        foreach mockextension:Span span in mockextension:getFinishedSpans(serviceName) {
            string? name = span.tags["destination.name"];
            if name is string && name.startsWith("/obs") {
                spans.push(span);
            }
        }
    }
    return spans;
}

@test:Config {groups: [OBS_GROUP, OBS_SPAN_GROUP], dependsOn: [testObservedProxiedConnection]}
function testObservedSpanTags() {
    mockextension:Span[] spans = obsSpans();
    test:assertTrue(spans.length() > 0, "no span of these tests was found");

    // The client calls are tagged with the endpoint they talk to, and a written message with its size
    mockextension:Span[] clientWrites = spans.filter(span => span.tags["destination.name"] == "/obsEcho/lobby"
        && span.tags["src.function.name"] == "writeTextMessage");
    test:assertEquals(clientWrites.length(), 2);
    foreach mockextension:Span span in clientWrites {
        test:assertEquals(span.tags["server.address"], "localhost");
        test:assertEquals(span.tags["server.port"], OBS_PORT.toString());
        test:assertEquals(span.tags["destination.kind"], "endpoint");
        test:assertEquals(span.tags["event.type"], "message");
        test:assertEquals(span.tags["module"], "websocket");
        test:assertEquals(span.tags["type"], "client");
    }
    test:assertEquals(clientWrites.map(span => span.tags["event.size"] ?: "").sort(), ["5", "6"]);
    test:assertEquals(spans.filter(span => span.tags["destination.name"] == "/obsEcho/lobby"
        && span.tags["src.function.name"] == "writeBinaryMessage")[0].tags["event.size"], "7");
    foreach string call in ["ping", "pong", "readTextMessage", "readBinaryMessage", "readMessage", "close"] {
        test:assertTrue(spans.some(span => span.tags["destination.name"] == "/obsEcho/lobby"
                && span.tags["src.function.name"] == call), "no span of the client call " + call);
    }

    // The handler spans are tagged with the listener's endpoint and the handler's name
    mockextension:Span[] handlers = spans.filter(span => span.tags["handler.name"] is string);
    test:assertTrue(handlers.length() > 0, "no handler span was found");
    foreach mockextension:Span span in handlers {
        test:assertEquals(span.tags["server.port"], OBS_PORT.toString());
        test:assertEquals(span.tags["destination.kind"], "endpoint");
        test:assertEquals(span.tags["type"], "listener");
        test:assertEquals(span.tags["destination.name"], span.tags["destination.template"]);
        // The existing protocol tag of the handler spans is kept
        test:assertEquals(span.tags["protocol"], "ws");
    }
    foreach string handlerName in ["onTextMessage", "onBinaryMessage", "onPing", "onError"] {
        test:assertTrue(handlers.some(span => span.tags["handler.name"] == handlerName),
                "no span of the handler " + handlerName);
    }
    // The caller's calls in a handler are tagged too
    test:assertTrue(spans.some(span => span.tags["destination.name"] == OBS_ECHO_TEMPLATE
            && span.tags["src.function.name"] == "writeBinaryMessage" && span.tags["event.size"] == "7"
            && span.tags["type"] == "listener"), "no span of the caller's write");
}

// The mock tracer propagates no context in headers, so these spans are checked for their tags and their in-process
// parents; the trace context carried by the upgrade request is covered by the native tests
@test:Config {groups: [OBS_GROUP, OBS_SPAN_GROUP], dependsOn: [testObservedProxiedConnection]}
function testObservedUpgradeAndHandlerSpans() {
    mockextension:Span[] spans = obsSpans();

    // Each upgrade of the echo service (the lobby, the closed and the proxied connection) has a server span with the
    // listener's tags
    mockextension:Span[] upgrades = spans.filter(span => span.tags["destination.name"] == OBS_ECHO_TEMPLATE
        && span.tags["src.service.resource"] == "true");
    test:assertTrue(upgrades.length() >= 3, "too few upgrade spans: " + upgrades.length().toString());
    foreach mockextension:Span upgrade in upgrades {
        test:assertEquals(upgrade.operationName, "get /^");
        test:assertEquals(upgrade.tags["span.kind"], "server");
        test:assertEquals(upgrade.tags["server.port"], OBS_PORT.toString());
        test:assertEquals(upgrade.tags["destination.kind"], "endpoint");
        test:assertEquals(upgrade.tags["destination.template"], OBS_ECHO_TEMPLATE);
        test:assertEquals(upgrade.tags["module"], "websocket");
        test:assertEquals(upgrade.tags["protocol"], "websocket");
        test:assertEquals(upgrade.tags["type"], "listener");
    }
    // The upgrade that carried a traceparent header has a span too
    test:assertTrue(spans.some(span => span.tags["destination.name"] == OBS_PROXY_TEMPLATE
            && span.tags["src.service.resource"] == "true"), "no upgrade span of the proxy");

    // The proxy's handler opened a connection: the calls on it are children of the handler span, with the tags of
    // the endpoint they talk to
    mockextension:Span[] proxyHandlers = spans.filter(span => span.tags["handler.name"] == "onTextMessage"
        && span.tags["destination.name"] == OBS_PROXY_TEMPLATE);
    test:assertEquals(proxyHandlers.length(), 1);
    mockextension:Span proxyHandler = proxyHandlers[0];
    mockextension:Span[] backendCalls = spans.filter(span => span.parentId == proxyHandler.spanId);
    test:assertEquals(backendCalls.map(span => span.tags["src.function.name"] ?: "").sort(),
            ["close", "readTextMessage", "writeTextMessage"]);
    foreach mockextension:Span call in backendCalls {
        test:assertEquals(call.traceId, proxyHandler.traceId);
        test:assertEquals(call.tags["destination.name"], "/obsEcho/proxied");
        test:assertEquals(call.tags["type"], "client");
        test:assertEquals(call.tags["server.address"], "localhost");
    }
}
