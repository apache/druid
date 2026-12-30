/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.guice;

import com.google.inject.ProvisionException;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.error.DruidException;
import org.apache.druid.query.DruidProcessingConfig;
import org.apache.druid.utils.RuntimeInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.Set;


public class DruidProcessingModuleTest
{

  @Test
  public void testMemoryCheckThrowsException()
  {
    // JDK 9 and above do not support checking for direct memory size
    // so this test only validates functionality for Java 8.
    try {
      new RuntimeInfo().getDirectMemorySizeBytes();
    }
    catch (UnsupportedOperationException e) {
      Assumptions.assumeTrue(false, e::getMessage);
    }

    Assertions.assertThrows(ProvisionException.class, () -> {
      DruidProcessingModule module = new DruidProcessingModule();
      module.getIntermediateResultsPool(
          new DruidProcessingConfig()
          {
            @Override
            public String getFormatString()
            {
              return "test";
            }

            @Override
            public int intermediateComputeSizeBytes()
            {
              return Integer.MAX_VALUE;
            }
          },
          new RuntimeInfo(),
          Set.of(NodeRole.HISTORICAL)
      );
    });
  }

  @Test
  public void testAllocationFailureNamesServerAndSettings()
  {
    final DruidProcessingConfig config = new DruidProcessingConfig()
    {
      @Override
      public int intermediateComputeSizeBytes()
      {
        return 1024;
      }
    };
    final OutOfMemoryError oom = new OutOfMemoryError("Cannot reserve direct buffer memory");

    final DruidException e =
        DruidProcessingModule.processingBufferAllocationFailure(config, Set.of(NodeRole.HISTORICAL), oom);
    Assertions.assertEquals(
        "Not enough direct memory on historical to allocate a processing buffer of size[1,024]. "
        + "Increase -XX:MaxDirectMemorySize, or reduce druid.processing.buffer.sizeBytes, "
        + "druid.processing.numThreads, or druid.processing.numMergeBuffers. "
        + "Cause: Cannot reserve direct buffer memory",
        e.getMessage()
    );
    Assertions.assertEquals(DruidException.Persona.OPERATOR, e.getTargetPersona());
    Assertions.assertEquals(DruidException.Category.CAPACITY_EXCEEDED, e.getCategory());
    Assertions.assertSame(oom, e.getCause());

    // Command line tools have no role.
    Assertions.assertTrue(
        DruidProcessingModule.processingBufferAllocationFailure(config, Set.of(), oom)
                             .getMessage()
                             .startsWith("Not enough direct memory on this process to allocate")
    );
  }

  @Test
  public void testMemoryCheckIsChillByDefaultIfNothingSet()
  {
    DruidProcessingConfig config = new DruidProcessingConfig()
    {
      @Override
      public String getFormatString()
      {
        return "processing-test-%s";
      }
    };

    DruidProcessingModule module = new DruidProcessingModule();
    config.getNumInitalBuffersForIntermediatePool();
    module.getIntermediateResultsPool(config, new RuntimeInfo(), Set.of(NodeRole.HISTORICAL));
  }
}
