/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.yarn.server.resourcemanager;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.yarn.api.records.NodeAttribute;
import org.apache.hadoop.yarn.api.records.NodeAttributeType;
import org.apache.hadoop.yarn.api.records.NodeId;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.event.AsyncDispatcher;
import org.apache.hadoop.yarn.event.Event;
import org.apache.hadoop.yarn.event.EventHandler;
import org.apache.hadoop.yarn.nodelabels.NodeAttributeStore;
import org.apache.hadoop.yarn.server.resourcemanager.nodelabels.FileSystemNodeAttributeStore;
import org.apache.hadoop.yarn.server.resourcemanager.nodelabels.NodeAttributesManagerImpl;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.NodeAttributesUpdateSchedulerEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests verify that the read lock and defensive copy implementation prevents race condition.
 */
public class TestRefreshNodeAttributesConcurrency {

  private NodeAttributesManagerImpl attributesManager;
  private RMContext rmContext;
  private AsyncDispatcher dispatcher;
  private EventHandler<Event> eventHandler;
  private static final String TEST_HOST = "testhost";
  private static final String TEST_PREFIX = "yarn.test.io";

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() throws IOException {
    Configuration conf = new Configuration();
    attributesManager = new NodeAttributesManagerImpl();
    conf.setClass(YarnConfiguration.FS_NODE_ATTRIBUTE_STORE_IMPL_CLASS,
        FileSystemNodeAttributeStore.class, NodeAttributeStore.class);
    conf = NodeAttributeTestUtils.getRandomDirConf(conf);

    // Set up mock RMContext and dispatcher
    rmContext = mock(RMContextImpl.class);
    dispatcher = mock(AsyncDispatcher.class);
    eventHandler = mock(EventHandler.class);

    when(rmContext.getDispatcher()).thenReturn(dispatcher);
    when(dispatcher.getEventHandler()).thenReturn(eventHandler);

    attributesManager.init(conf);
    attributesManager.start();
    attributesManager.setRMContext(rmContext);
  }

  @AfterEach
  void tearDown() {
    if (attributesManager != null) {
      attributesManager.stop();
    }
  }

  private Set<NodeAttribute> createTestAttributes(int count) {
    Set<NodeAttribute> attributes = new HashSet<>();
    for (int i = 0; i < count; i++) {
      NodeAttribute attribute = NodeAttribute.newInstance(
          TEST_PREFIX, "attr_" + i, NodeAttributeType.STRING,
          "value_" + i);
      attributes.add(attribute);
    }
    return attributes;
  }

  @Test
  @DisplayName("Test defensive copy prevents modification of returned attribute set")
  public void testDefensiveCopyPreventsModification() throws IOException {
    // Add attributes to the test host
    Map<String, Set<NodeAttribute>> toAddAttributes = new HashMap<>();
    Set<NodeAttribute> attributes = createTestAttributes(5);
    toAddAttributes.put(TEST_HOST, attributes);
    attributesManager.addNodeAttributes(toAddAttributes);

    NodeId nodeId = NodeId.newInstance(TEST_HOST, 8042);

    // Call refreshNodeAttributesToScheduler
    attributesManager.refreshNodeAttributesToScheduler(nodeId);

    // Verify event was sent and capture it
    ArgumentCaptor<NodeAttributesUpdateSchedulerEvent> eventCaptor =
        ArgumentCaptor.forClass(NodeAttributesUpdateSchedulerEvent.class);
    verify(eventHandler, times(2)).handle(eventCaptor.capture());

    NodeAttributesUpdateSchedulerEvent capturedEvent = eventCaptor.getValue();
    Map<String, Set<NodeAttribute>> eventAttributes = capturedEvent.getUpdatedNodeToAttributes();

    // Verify defensive copy was created
    Assertions.assertTrue(eventAttributes.containsKey(TEST_HOST),
        "Event should contain the test host");
    Assertions.assertEquals(attributes.size(), eventAttributes.get(TEST_HOST).size(),
        "Event should contain correct number of attributes");

    // Get the original attributes and the event attributes
    Set<NodeAttribute> originalAttributes = attributesManager.getAttributesForNode(TEST_HOST)
        .keySet();
    Set<NodeAttribute> eventAttributeSet = eventAttributes.get(TEST_HOST);

    // Verify they have the same content but are different objects (defensive copy)
    Assertions.assertEquals(originalAttributes, eventAttributeSet,
        "Attribute sets should have same content");
    Assertions.assertNotSame(originalAttributes, eventAttributeSet,
        "Event attributes should be a defensive copy");
  }

  @Test
  @DisplayName("Test concurrent refresh and modify operations don't cause"
      + " ConcurrentModificationException")
  void testConcurrentRefreshAndModify() throws Exception {
    // Add initial attributes
    Map<String, Set<NodeAttribute>> toAddAttributes = new HashMap<>();
    Set<NodeAttribute> initialAttributes = createTestAttributes(10);
    toAddAttributes.put(TEST_HOST, initialAttributes);
    attributesManager.addNodeAttributes(toAddAttributes);

    final NodeId nodeId = NodeId.newInstance(TEST_HOST, 8042);
    final AtomicBoolean concurrentModificationExceptionOccurred =
        new AtomicBoolean(false);
    final AtomicInteger refreshOperations = new AtomicInteger(0);
    final AtomicInteger modifyOperations = new AtomicInteger(0);
    final CountDownLatch startLatch = new CountDownLatch(1);
    final CountDownLatch completionLatch = new CountDownLatch(3);

    ExecutorService executor = Executors.newFixedThreadPool(3);

    try {
      // Thread 1: Continuously refresh node attributes
      executor.submit(() -> {
        try {
          startLatch.await();
          for (int i = 0; i < 100; i++) {
            attributesManager.refreshNodeAttributesToScheduler(nodeId);
            refreshOperations.incrementAndGet();
            Thread.sleep(1);
          }
        } catch (Exception e) {
          if (e instanceof java.util.ConcurrentModificationException ||
              (e.getCause() != null && e.getCause()
                  instanceof java.util.ConcurrentModificationException)) {
            concurrentModificationExceptionOccurred.set(true);
          }
        } finally {
          completionLatch.countDown();
        }
      });

      // Thread 2: Add attributes
      executor.submit(() -> {
        try {
          startLatch.await();
          for (int i = 0; i < 50; i++) {
            Map<String, Set<NodeAttribute>> newAttributes = new HashMap<>();
            Set<NodeAttribute> attrs = new HashSet<>();
            attrs.add(NodeAttribute.newInstance(TEST_PREFIX, "add_attr_" + i,
                NodeAttributeType.STRING, "add_value_" + i));
            newAttributes.put(TEST_HOST, attrs);
            attributesManager.addNodeAttributes(newAttributes);
            modifyOperations.incrementAndGet();
            Thread.sleep(2);
          }
        } catch (Exception e) {
          // Log but don't fail the test for modification operations
        } finally {
          completionLatch.countDown();
        }
      });

      // Thread 3: Remove attributes
      executor.submit(() -> {
        try {
          startLatch.await();
          for (int i = 0; i < 30; i++) {
            Map<String, Set<NodeAttribute>> toRemove = new HashMap<>();
            Set<NodeAttribute> attrs = new HashSet<>();
            attrs.add(NodeAttribute.newInstance(TEST_PREFIX, "attr_" + (i % 10),
                NodeAttributeType.STRING, "value_" + (i % 10)));
            toRemove.put(TEST_HOST, attrs);
            attributesManager.removeNodeAttributes(toRemove);
            modifyOperations.incrementAndGet();
            Thread.sleep(3);
          }
        } catch (Exception e) {
          // Log but don't fail the test for modification operations
        } finally {
          completionLatch.countDown();
        }
      });

      // Start all threads
      startLatch.countDown();

      // Wait for completion
      boolean completed = completionLatch.await(30, TimeUnit.SECONDS);
      Assertions.assertTrue(completed, "All threads should complete within timeout");

      // Verify no ConcurrentModificationException occurred
      Assertions.assertFalse(concurrentModificationExceptionOccurred.get(),
          "ConcurrentModificationException should not occur with proper read "
              + "locking and defensive copy");

      // Verify operations actually ran
      Assertions.assertTrue(refreshOperations.get() > 0,
          "Refresh operations should have executed");
      Assertions.assertTrue(modifyOperations.get() > 0,
          "Modify operations should have executed");

    } finally {
      executor.shutdown();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }
}
