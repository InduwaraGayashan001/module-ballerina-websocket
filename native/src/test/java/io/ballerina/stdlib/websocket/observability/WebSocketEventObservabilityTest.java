/*
 * Copyright (c) 2026, WSO2 LLC. (https://www.wso2.com).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.stdlib.websocket.observability;

import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.Module;
import io.ballerina.runtime.api.Runtime;
import io.ballerina.runtime.api.creators.ErrorCreator;
import io.ballerina.runtime.api.repository.Repository;
import io.ballerina.runtime.api.types.Parameter;
import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BLink;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.metrics.Tag;
import io.ballerina.runtime.observability.tracer.BSpan;
import io.ballerina.stdlib.http.transport.message.HttpCarbonMessage;
import io.ballerina.stdlib.websocket.server.WebSocketConnectionInfo;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Proxy;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Tests the parts of the WebSocket event observability that do not need a connection.
 */
public class WebSocketEventObservabilityTest {

    private static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    @Test
    public void testEndpointOfUrl() {
        String[] endpoint = WebSocketEventObserver.parseUrl("ws://Echo.Example.COM:9090/chat/room1?token=secret#x");
        Assert.assertEquals(endpoint[0], "echo.example.com");
        Assert.assertEquals(endpoint[1], "9090");
        Assert.assertEquals(endpoint[2], "/chat/room1");
        Assert.assertFalse(String.join(",", endpoint).contains("secret"));
    }

    @Test
    public void testDefaultPorts() {
        Assert.assertEquals(WebSocketEventObserver.parseUrl("ws://localhost/ws")[1], "80");
        Assert.assertEquals(WebSocketEventObserver.parseUrl("wss://localhost/ws")[1], "443");
        Assert.assertEquals(WebSocketEventObserver.parseUrl("WSS://localhost")[1], "443");
    }

    @Test
    public void testCredentialsAreNotInEndpoint() {
        String[] endpoint = WebSocketEventObserver.parseUrl("wss://alice:s3cret@host.example.com/feed");
        Assert.assertEquals(endpoint[0], "host.example.com");
        Assert.assertEquals(endpoint[2], "/feed");
        Assert.assertFalse(String.join(",", endpoint).contains("alice"));
        Assert.assertFalse(String.join(",", endpoint).contains("s3cret"));
    }

    @Test
    public void testEmptyPathIsRoot() {
        Assert.assertEquals(WebSocketEventObserver.parseUrl("ws://localhost:21003")[2], "/");
    }

    @Test
    public void testIpv6Url() {
        String[] endpoint = WebSocketEventObserver.parseUrl("ws://[::1]:8080/ws");
        Assert.assertEquals(endpoint[0], "::1");
        Assert.assertEquals(endpoint[1], "8080");
    }

    @Test
    public void testMalformedUrl() {
        Assert.assertEquals(WebSocketEventObserver.parseUrl("not a url"), new String[]{"none", "none", "none"});
        Assert.assertEquals(WebSocketEventObserver.parseUrl(""), new String[]{"none", "none", "none"});
        Assert.assertEquals(WebSocketEventObserver.parseUrl(null), new String[]{"none", "none", "none"});
    }

    @Test
    public void testListenerEndpoint() throws Exception {
        String[] endpoint = WebSocketEventObserver.socketEndpoint(
                new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 9090));
        Assert.assertEquals(endpoint[0], "127.0.0.1");
        Assert.assertEquals(endpoint[1], "9090");
    }

    @Test
    public void testListenerEndpointIpv6() throws Exception {
        String[] endpoint = WebSocketEventObserver.socketEndpoint(
                new InetSocketAddress(InetAddress.getByName("::1"), 21001));
        Assert.assertFalse(endpoint[0].contains("%"));
        Assert.assertTrue(endpoint[0].contains(":"));
        Assert.assertEquals(endpoint[1], "21001");
    }

    @Test
    public void testUnknownListenerEndpoint() {
        Assert.assertEquals(WebSocketEventObserver.socketEndpoint(null), new String[]{"none", "none"});
    }

    @Test
    public void testDestinationTemplate() {
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate("/chat", new String[]{"."}), "/chat");
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate("/chat", new String[]{"^"}), "/chat/*");
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate("/chat", new String[]{"rooms", "^"}),
                "/chat/rooms/*");
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate("/", new String[]{"feed", "^^"}),
                "/feed/**");
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate(null, null), "/");
    }

    @Test
    public void testErrorType() {
        Assert.assertEquals(WebSocketEventObserver.errorType(null), "none");
        Assert.assertEquals(WebSocketEventObserver.errorType(new IOException("reset")), "IOException");
        Assert.assertEquals(WebSocketEventObserver.errorType(new RuntimeException() { }), "_OTHER");
    }

    @Test
    public void testUtf8Length() {
        String twoBytes = "h" + (char) 0xE9 + "llo";
        String threeBytes = (char) 0x20AC + "10";
        String fourBytes = new String(Character.toChars(0x1F600)) + " smile";
        for (String text : new String[]{"", "hello", twoBytes, threeBytes, fourBytes}) {
            Assert.assertEquals(WebSocketEventObserver.utf8Length(text),
                    text.getBytes(StandardCharsets.UTF_8).length, text);
        }
        Assert.assertEquals(WebSocketEventObserver.utf8Length(null), 0);
    }

    @Test
    public void testOpenCloseOfListenerConnection() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "listener", "127.0.0.1", "9090",
                "/chat");
        observer.opened("c1");
        Assert.assertTrue(observer.isLinkUp());
        observer.connectionClosed("c1");
        Assert.assertFalse(observer.isLinkUp());
        // A second close of the same connection changes nothing
        observer.connectionClosed("c1");
        Assert.assertFalse(observer.isLinkUp());
    }

    @Test
    public void testReconnectOfClient() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "client", "localhost", "80", "/ws");
        observer.opened("c1");
        observer.connectionClosed("c1");
        Assert.assertFalse(observer.isLinkUp());
        observer.opened("c2");
        Assert.assertTrue(observer.isLinkUp());
    }

    @Test
    public void testLateCloseOfReplacedConnectionIsIgnored() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "client", "localhost", "80", "/ws");
        observer.opened("c1");
        // The reconnect completes before the end of the first connection is reported
        observer.opened("c2");
        observer.connectionClosed("c1");
        Assert.assertTrue(observer.isLinkUp());
        observer.connectionClosed("c2");
        Assert.assertFalse(observer.isLinkUp());
    }

    @Test
    public void testDisabledObserverKeepsNoState() {
        WebSocketEventObserver observer = new WebSocketEventObserver(false, "client", "localhost", "80", "/ws");
        observer.opened("c1");
        Assert.assertFalse(observer.isLinkUp());
        Assert.assertFalse(WebSocketEventObserver.of((BObject) null).isEnabled());
    }

    @Test
    public void testTraceHeadersOfUpgradeRequest() {
        HttpHeaders headers = new DefaultHttpHeaders();
        headers.add("Traceparent", TRACEPARENT);
        headers.add("tracestate", "vendor=1");
        headers.add("Authorization", "Bearer token");
        Map<String, String> traceHeaders = WebSocketEventTracingUtil.traceHeadersOf(headers);
        Assert.assertEquals(traceHeaders.get("traceparent"), TRACEPARENT);
        Assert.assertEquals(traceHeaders.get("tracestate"), "vendor=1");
        Assert.assertEquals(traceHeaders.size(), 2);
    }

    @Test
    public void testNoTraceparentNoContext() {
        HttpHeaders headers = new DefaultHttpHeaders();
        headers.add("tracestate", "vendor=1");
        Assert.assertTrue(WebSocketEventTracingUtil.traceHeadersOf(headers).isEmpty());
        Assert.assertTrue(WebSocketEventTracingUtil.traceHeadersOf((HttpHeaders) null).isEmpty());
    }

    @Test
    public void testApplicationHeadersWin() {
        Map<String, String> custom = new HashMap<>();
        custom.put("TraceParent", "00-11111111111111111111111111111111-2222222222222222-01");
        custom.put("x-app", "1");
        Map<String, String> trace = new HashMap<>();
        trace.put("traceparent", TRACEPARENT);
        trace.put("tracestate", "vendor=1");
        trace.put("baggage", "k=v");
        Map<String, String> merged = WebSocketEventTracingUtil.withTraceHeaders(custom, trace);
        Assert.assertEquals(merged.get("TraceParent"), "00-11111111111111111111111111111111-2222222222222222-01");
        Assert.assertNull(merged.get("traceparent"));
        Assert.assertNull(merged.get("tracestate"));
        Assert.assertEquals(merged.get("baggage"), "k=v");
        Assert.assertEquals(merged.get("x-app"), "1");
        Assert.assertEquals(merged.size(), 3);

        custom.put("TraceState", "app=1");
        merged = WebSocketEventTracingUtil.withTraceHeaders(custom, trace);
        Assert.assertEquals(merged.get("TraceState"), "app=1");
        Assert.assertNull(merged.get("tracestate"));
    }

    @Test
    public void testCapturedTracestateFollowsCapturedTraceparent() {
        Map<String, String> merged = WebSocketEventTracingUtil.withTraceHeaders(Map.of("x-app", "1"),
                Map.of("traceparent", TRACEPARENT, "tracestate", "vendor=1"));
        Assert.assertEquals(merged.get("traceparent"), TRACEPARENT);
        Assert.assertEquals(merged.get("tracestate"), "vendor=1");
    }

    @Test
    public void testUnhandledFragmentsAreSummed() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "listener", "localhost", "9090", "/ws");
        Assert.assertEquals(observer.unhandledMessageBytes(3, false), 3);
        Assert.assertEquals(observer.unhandledMessageBytes(2, true), 5);
        Assert.assertEquals(observer.unhandledMessageBytes(4, true), 4);
        observer.unhandledMessageBytes(3, false);
        observer.opened("c1");
        Assert.assertEquals(observer.unhandledMessageBytes(2, true), 2);
    }

    @Test
    public void testNoTraceHeadersKeepsCustomHeaders() {
        Map<String, String> merged = WebSocketEventTracingUtil.withTraceHeaders(Map.of("x-app", "1"), Map.of());
        Assert.assertEquals(merged, Map.of("x-app", "1"));
        Assert.assertTrue(WebSocketEventTracingUtil.withTraceHeaders(null, null).isEmpty());
    }

    @Test
    public void testUrlWithoutHost() {
        Assert.assertEquals(WebSocketEventObserver.parseUrl("ws:///chat"), new String[]{"none", "none", "none"});
        Assert.assertEquals(WebSocketEventObserver.parseUrl("   "), new String[]{"none", "none", "none"});
        Assert.assertEquals(WebSocketEventObserver.parseUrl(" ws://Host:7/a/b "),
                new String[]{"host", "7", "/a/b"});
    }

    @Test
    public void testUnresolvedListenerEndpoint() {
        String[] endpoint = WebSocketEventObserver.socketEndpoint(InetSocketAddress.createUnresolved("Edge.Local", 0));
        Assert.assertEquals(endpoint, new String[]{"edge.local", "none"});
    }

    @Test
    public void testListenerEndpointWithScope() throws Exception {
        byte[] linkLocal = InetAddress.getByName("fe80::1").getAddress();
        String[] endpoint = WebSocketEventObserver.socketEndpoint(
                new InetSocketAddress(Inet6Address.getByAddress(null, linkLocal, 1), 9443));
        Assert.assertEquals(endpoint, new String[]{"fe80:0:0:0:0:0:0:1", "9443"});
    }

    @Test
    public void testDestinationTemplateSkipsEmptySegments() {
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate("", new String[]{null, "", "feed"}), "/feed");
        Assert.assertEquals(WebSocketEventObserver.destinationTemplate("/base/", new String[]{"^", "x"}),
                "/base/*/x");
    }

    @Test
    public void testErrorTypeOfBallerinaError() {
        Assert.assertEquals(WebSocketEventObserver.errorType(ErrorCreator.createError(StringUtils.fromString("x"))),
                "error");
    }

    @Test
    public void testEmptyTagValuesAreNone() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "client", "", null, "");
        Assert.assertEquals(observer.getServerAddress(), "none");
        Assert.assertEquals(observer.getServerPort(), "none");
        Assert.assertEquals(observer.getDestination(), "none");
        Map<String, String> tags = WebSocketEventTracingUtil.standardSpanTags(observer);
        Assert.assertEquals(tags, Map.of("server.address", "none", "server.port", "none",
                "destination.kind", "endpoint", "destination.name", "none"));
    }

    @Test
    public void testObserverOfEndpoint() {
        Map<String, Object> nativeData = new HashMap<>();
        BObject client = endpoint(nativeData, false);
        WebSocketEventObserver observer = WebSocketEventObserver.attachToClient(client, "wss://feed.example.com/x");
        Assert.assertSame(WebSocketEventObserver.of(client), observer);
        Assert.assertEquals(observer.getServerAddress(), "feed.example.com");
        Assert.assertEquals(observer.getServerPort(), "443");
        Assert.assertEquals(observer.getDestination(), "/x");
        // Observability is off in these tests
        Assert.assertFalse(observer.isEnabled());

        BObject caller = endpoint(new HashMap<>(), false);
        WebSocketEventObserver callerObserver = WebSocketEventObserver.attachToCaller(caller,
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 9090), "/chat/*",
                Map.of("traceparent", TRACEPARENT));
        Assert.assertSame(WebSocketEventObserver.of(caller), callerObserver);
        Assert.assertEquals(callerObserver.getDestination(), "/chat/*");
        Assert.assertEquals(callerObserver.getConnectionTraceContext(), Map.of("traceparent", TRACEPARENT));
        callerObserver.setConnectionTraceContext(null);
        Assert.assertTrue(callerObserver.getConnectionTraceContext().isEmpty());
    }

    @Test
    public void testObserverOfBrokenOrForeignEndpoint() {
        Assert.assertFalse(WebSocketEventObserver.of(endpoint(new HashMap<>(), true)).isEnabled());
        Map<String, Object> nativeData = new HashMap<>();
        nativeData.put("WebSocketEventObserver", "not an observer");
        Assert.assertFalse(WebSocketEventObserver.of(endpoint(nativeData, false)).isEnabled());
        Assert.assertFalse(WebSocketEventObserver.of((WebSocketConnectionInfo) null).isEnabled());
    }

    @Test
    public void testDisabledObserverRecordsNothing() {
        WebSocketEventObserver observer = new WebSocketEventObserver(false, "listener", "127.0.0.1", "9090", "/ws");
        observer.received("success", "none", "onTextMessage", 3);
        observer.receivedWithoutHandler(3);
        observer.receivedFragmentWithoutHandler(3, false);
        observer.receivedFragmentWithoutHandler(3, true);
        observer.receivedAndBound("onTextMessage", System.nanoTime(), 3);
        observer.receivedNotBound("onTextMessage", new IOException("bad"), System.nanoTime(), 3);
        observer.published(true, 3);
        observer.published(false, 0);
        observer.connectionClosed("c1");
        Assert.assertFalse(observer.isLinkUp());
        Assert.assertNull(observer.tagRuntimeCall(null));
        // Fragments of a disabled observer are not summed
        Assert.assertEquals(observer.unhandledMessageBytes(0, true), 0);
    }

    @Test
    public void testEnabledObserverWithMetricsOff() {
        // Metrics are off in these tests, so the observer keeps its link state but reports nothing
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "listener", "127.0.0.1", "9090", "/ws");
        observer.connectionClosed("c1");
        Assert.assertFalse(observer.isLinkUp());
        observer.opened("c1");
        // The same connection opening again changes nothing
        observer.opened("c1");
        observer.opened(null);
        Assert.assertTrue(observer.isLinkUp());
        observer.received("success", null, null, 0);
        observer.receivedFragmentWithoutHandler(4, false);
        observer.receivedFragmentWithoutHandler(4, true);
        observer.receivedAndBound("onBinaryMessage", System.nanoTime(), 4);
        observer.receivedNotBound("onBinaryMessage", ErrorCreator.createError(StringUtils.fromString("x")),
                System.nanoTime(), 4);
        observer.published(true, 4);
        observer.published(false, 0);
        Assert.assertNull(observer.tagRuntimeCall(null));
        observer.connectionClosed(null);
        Assert.assertFalse(observer.isLinkUp());
    }

    @Test
    public void testRuntimeContextTags() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "listener", "127.0.0.1", "9090", "/ws");
        observer.tagRuntimeContext(null);
        ObserverContext context = new ObserverContext();
        observer.tagRuntimeContext(context);
        Map<String, String> tags = tagsOf(context);
        Assert.assertEquals(tags.get("module"), "websocket");
        Assert.assertEquals(tags.get("protocol"), "websocket");
        Assert.assertEquals(tags.get("type"), "listener");
        Assert.assertEquals(tags.get("destination.template"), "/ws");
        Assert.assertEquals(tags.get("host"), WebSocketEventMetricsUtil.getInstanceUrl());
        Assert.assertFalse(tags.containsKey("server.address"));
    }

    @Test
    public void testRuntimeContextKeepsProtocol() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "listener", "127.0.0.1", "9090", "/ws");
        ObserverContext context = new ObserverContext();
        context.addTag("protocol", "ws");
        observer.tagRuntimeContext(context);
        Map<String, String> tags = tagsOf(context);
        Assert.assertEquals(tags.get("protocol"), "ws");
        Assert.assertEquals(tags.get("module"), "websocket");
    }

    @Test
    public void testEventObserverContextTags() {
        Map<String, String> tags = tagsOf(new WebSocketEventObserverContext("client", null, null, null));
        Assert.assertEquals(tags, Map.of("module", "websocket", "protocol", "websocket", "type", "client",
                "server.address", "none", "server.port", "none", "destination.template", "none",
                "destination.kind", "endpoint"));
        tags = tagsOf(new WebSocketEventObserverContext("listener", "::1", "80", "/a"));
        Assert.assertEquals(tags.get("server.address"), "::1");
        Assert.assertEquals(tags.get("destination.template"), "/a");
        Assert.assertEquals(tagsOf(new WebSocketEventObserverContext("client", "h", "1", "")).get(
                "destination.template"), "none");
    }

    @Test
    public void testTracingOffCreatesNoContext() {
        Assert.assertTrue(WebSocketEventTracingUtil.currentTraceHeaders(null).isEmpty());
        Assert.assertNull(WebSocketEventTracingUtil.startCall(null, null));
        WebSocketEventTracingUtil.traceMessage(null, 5);
        WebSocketEventTracingUtil.traceMessage(new ObserverContext(), 5);
        Assert.assertNull(WebSocketEventTracingUtil.spanOf(null));
        Assert.assertNull(WebSocketEventTracingUtil.spanOf(new ObserverContext()));
        Assert.assertNull(WebSocketEventTracingUtil.createUpgradeContext(null, "/ws"));
        Assert.assertNull(WebSocketEventTracingUtil.createUpgradeContext(upgradeRequest(), "/ws"));
        Assert.assertNull(WebSocketEventTracingUtil.createHandlerContext(null, "onTextMessage"));
    }

    @Test
    public void testConnectionTraceContextOfUpgradeRequest() {
        Assert.assertTrue(WebSocketEventTracingUtil.connectionTraceContextOf(null).isEmpty());
        HttpCarbonMessage request = upgradeRequest();
        Assert.assertTrue(WebSocketEventTracingUtil.connectionTraceContextOf(request).isEmpty());

        WebSocketUpgradeObserverContext context = new WebSocketUpgradeObserverContext(
                Map.of("traceparent", TRACEPARENT), Map.of("server.port", "9090"));
        request.setProperty("WebSocketUpgradeObserverContext", context);
        // Without a span the connection continues the trace of the upgrade request
        Assert.assertEquals(WebSocketEventTracingUtil.connectionTraceContextOf(request),
                Map.of("traceparent", TRACEPARENT));
        Assert.assertEquals(context.getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES),
                Map.of("traceparent", TRACEPARENT));
        context.setSpan(null);
        Assert.assertEquals(context.connectionTraceContext(), Map.of("traceparent", TRACEPARENT));
    }

    @Test
    public void testUntracedUpgradeRequest() {
        WebSocketUpgradeObserverContext context = new WebSocketUpgradeObserverContext(null, Map.of());
        Assert.assertTrue(context.connectionTraceContext().isEmpty());
        Assert.assertNull(context.getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES));
    }

    @Test
    public void testTraceHeadersOfMap() {
        Assert.assertTrue(WebSocketEventTracingUtil.traceHeadersOf((Map<String, String>) null).isEmpty());
        Assert.assertEquals(WebSocketEventTracingUtil.traceHeadersOf(Map.of("traceparent", TRACEPARENT,
                "tracestate", "", "baggage", "k=v", "x-app", "1")), Map.of("traceparent", TRACEPARENT,
                "baggage", "k=v"));
    }

    @Test
    public void testNullTagValuesAreNone() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "listener", null, "", null);
        Assert.assertEquals(observer.getServerAddress(), "none");
        Assert.assertEquals(observer.getServerPort(), "none");
        Assert.assertEquals(observer.getDestination(), "none");
    }

    @Test
    public void testListenerEndpointWithoutHost() {
        Assert.assertEquals(WebSocketEventObserver.socketEndpoint(InetSocketAddress.createUnresolved("", 9090)),
                new String[]{"none", "9090"});
    }

    @Test
    public void testUtf8LengthOfUnpairedSurrogates() {
        // A surrogate without its pair is counted as one character of three bytes
        char high = (char) 0xD83D;
        char low = (char) 0xDE00;
        Assert.assertEquals(WebSocketEventObserver.utf8Length(String.valueOf(high)), 3);
        Assert.assertEquals(WebSocketEventObserver.utf8Length(high + "x"), 4);
        Assert.assertEquals(WebSocketEventObserver.utf8Length("x" + low), 4);
    }

    @Test
    public void testErrorTypeWithoutTypeName() {
        Assert.assertEquals(WebSocketEventObserver.errorType(new TypedError(typeNamed(null))), "_OTHER");
        Assert.assertEquals(WebSocketEventObserver.errorType(new TypedError(typeNamed(""))), "_OTHER");
        Assert.assertEquals(WebSocketEventObserver.errorType(new TypedError(typeNamed("ConnectionError"))),
                "ConnectionError");
        // An error whose type cannot be read
        Assert.assertEquals(WebSocketEventObserver.errorType(new TypedError(null)), "_OTHER");
    }

    @Test
    public void testObserverOfConnection() {
        BObject caller = endpoint(new HashMap<>(), false);
        WebSocketEventObserver observer = WebSocketEventObserver.attachToCaller(caller, null, "/ws", null);
        Assert.assertSame(WebSocketEventObserver.of(new WebSocketConnectionInfo(null, null, caller)), observer);
        Assert.assertEquals(observer.getServerAddress(), "none");
        Assert.assertTrue(observer.getConnectionTraceContext().isEmpty());
    }

    @Test
    public void testCloseOfConnectionOpenedWithoutId() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "client", "localhost", "80", "/ws");
        observer.opened(null);
        Assert.assertTrue(observer.isLinkUp());
        // The connection that opened has no id, so any close ends it
        observer.connectionClosed("c1");
        Assert.assertFalse(observer.isLinkUp());
    }

    @Test
    public void testCallsAreNotTaggedWithObservabilityOff() {
        WebSocketEventObserver observer = new WebSocketEventObserver(true, "client", "localhost", "80", "/ws");
        Environment env = new StubEnvironment();
        Assert.assertNull(observer.tagRuntimeCall(env));
        Assert.assertTrue(WebSocketEventTracingUtil.currentTraceHeaders(env).isEmpty());
        BObject client = endpoint(new HashMap<>(), false);
        WebSocketEventObserver.attachToClient(client, "ws://localhost/ws");
        Assert.assertNull(WebSocketEventTracingUtil.startCall(env, client));
    }

    @Test
    public void testConnectionTraceContextOfUnreadableRequest() {
        HttpCarbonMessage request = new HttpCarbonMessage(
                new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/ws")) {
            @Override
            public Object getProperty(String key) {
                throw new IllegalStateException("released");
            }
        };
        Assert.assertTrue(WebSocketEventTracingUtil.connectionTraceContextOf(request).isEmpty());
    }

    @Test
    public void testHandlerContextParentedToConnection() {
        WebSocketConnectionInfo connectionInfo = new WebSocketConnectionInfo(null, null,
                endpoint(new HashMap<>(), false));
        WebSocketHandlerObserverContext context = new WebSocketHandlerObserverContext(connectionInfo,
                Map.of("handler.name", "onTextMessage"), Map.of("traceparent", TRACEPARENT));
        Assert.assertEquals(context.getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES),
                Map.of("traceparent", TRACEPARENT));
        Assert.assertEquals(context.getServicePathOrClientUrl(), "ws://localhost:9090/ws");
        // A connection without a trace context starts a trace of its own
        Assert.assertNull(new WebSocketHandlerObserverContext(connectionInfo, Map.of(), Map.of())
                .getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES));
        Assert.assertNull(new WebSocketHandlerObserverContext(connectionInfo, Map.of(), null)
                .getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES));
        context.setSpan(null);
        Assert.assertNull(context.getSpan());
    }

    @Test
    public void testSpanThatCannotBeTaggedIsKept() throws Exception {
        BSpan span = untaggableSpan();
        WebSocketConnectionInfo connectionInfo = new WebSocketConnectionInfo(null, null,
                endpoint(new HashMap<>(), false));
        WebSocketHandlerObserverContext handlerContext = new WebSocketHandlerObserverContext(connectionInfo,
                Map.of("handler.name", "onTextMessage"), Map.of());
        handlerContext.setSpan(span);
        Assert.assertSame(handlerContext.getSpan(), span);

        WebSocketUpgradeObserverContext upgradeContext = new WebSocketUpgradeObserverContext(
                Map.of("traceparent", TRACEPARENT), Map.of("server.port", "9090"));
        upgradeContext.setSpan(span);
        Assert.assertSame(upgradeContext.getSpan(), span);
        // The upgrade span's context could not be read, so the connection continues the request's trace
        Assert.assertEquals(upgradeContext.connectionTraceContext(), Map.of("traceparent", TRACEPARENT));
    }

    private static HttpCarbonMessage upgradeRequest() {
        return new HttpCarbonMessage(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/ws"));
    }

    private static Map<String, String> tagsOf(ObserverContext context) {
        return context.getAllTags().stream().collect(Collectors.toMap(Tag::getKey, Tag::getValue));
    }

    // A Client or Caller that keeps its native data in the given map, or fails to read it
    private static BObject endpoint(Map<String, Object> nativeData, boolean failing) {
        return (BObject) Proxy.newProxyInstance(BObject.class.getClassLoader(), new Class<?>[]{BObject.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "addNativeData" -> {
                        nativeData.put((String) args[0], args[1]);
                        yield null;
                    }
                    case "getNativeData" -> {
                        if (failing) {
                            throw new IllegalStateException("no native data");
                        }
                        yield args == null ? nativeData : nativeData.get((String) args[0]);
                    }
                    case "getStringValue" -> StringUtils.fromString("ws://localhost:9090/ws");
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "endpoint";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    // A span whose tags cannot be set, as of an ended span of a tracer that rejects late tags
    private static BSpan untaggableSpan() throws Exception {
        Class<?> tracerClass = Class.forName("io.opentelemetry.api.trace.Tracer");
        Class<?> spanClass = Class.forName("io.opentelemetry.api.trace.Span");
        Object otelSpan = Proxy.newProxyInstance(spanClass.getClassLoader(), new Class<?>[]{spanClass},
                (proxy, method, args) -> {
                    throw new IllegalStateException("the span has ended");
                });
        Constructor<BSpan> constructor = BSpan.class.getDeclaredConstructor(tracerClass, spanClass);
        constructor.setAccessible(true);
        return constructor.newInstance(null, otelSpan);
    }

    private static Type typeNamed(String name) {
        return (Type) Proxy.newProxyInstance(Type.class.getClassLoader(), new Class<?>[]{Type.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getName" -> name;
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "type";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    // A Ballerina error of the given type; with no type, reading the type fails
    private static final class TypedError extends BError {

        private final transient Type type;

        TypedError(Type type) {
            super(StringUtils.fromString("failed"));
            this.type = type;
        }

        @Override
        public Type getType() {
            if (type == null) {
                throw new IllegalStateException("no type");
            }
            return type;
        }

        @Override
        public BString getErrorMessage() {
            return StringUtils.fromString("failed");
        }

        @Override
        public Object getDetails() {
            return null;
        }

        @Override
        public BError getCause() {
            return null;
        }

        @Override
        public String getPrintableStackTrace() {
            return "";
        }

        @Override
        public List<StackTraceElement> getCallStack() {
            return List.of();
        }

        @Override
        public Object copy(Map<Object, Object> refs) {
            return this;
        }

        @Override
        public Object frozenCopy(Map<Object, Object> refs) {
            return this;
        }

        @Override
        public String stringValue(BLink parent) {
            return "failed";
        }

        @Override
        public String expressionStringValue(BLink parent) {
            return "failed";
        }
    }

    private static final class StubEnvironment extends Environment {

        @Override
        public String getFunctionName() {
            return "writeTextMessage";
        }

        @Override
        public Parameter[] getFunctionPathParameters() {
            return new Parameter[0];
        }

        @Override
        public <T> T yieldAndRun(Supplier<T> supplier) {
            return supplier.get();
        }

        @Override
        public Runtime getRuntime() {
            return null;
        }

        @Override
        public Module getCurrentModule() {
            return null;
        }

        @Override
        public int getStrandId() {
            return 0;
        }

        @Override
        public String getStrandName() {
            return "main";
        }

        @Override
        public void setStrandLocal(String key, Object value) {
        }

        @Override
        public Object getStrandLocal(String key) {
            return null;
        }

        @Override
        public Repository getRepository() {
            return null;
        }
    }
}
