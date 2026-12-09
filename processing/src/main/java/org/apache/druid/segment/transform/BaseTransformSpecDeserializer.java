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

package org.apache.druid.segment.transform;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.druid.error.DruidException;

import java.io.IOException;

/**
 * Missing {@code type} is a {@link TransformSpec}. {@code "scan"} is a {@link ScanTransformSpec}.
 * Any other type fails instead of being read as an empty transform.
 */
public class BaseTransformSpecDeserializer extends JsonDeserializer<BaseTransformSpec>
{
  static final String SCAN_TYPE = "scan";

  @Override
  public BaseTransformSpec deserialize(final JsonParser parser, final DeserializationContext context) throws IOException
  {
    final JsonNode tree = parser.readValueAsTree();
    final JsonNode typeNode = tree.get("type");
    if (typeNode == null || typeNode.isNull()) {
      return tree.traverse(parser.getCodec()).readValueAs(TransformSpec.class);
    }
    final String type = typeNode.asText();
    if (SCAN_TYPE.equals(type)) {
      return tree.traverse(parser.getCodec()).readValueAs(ScanTransformSpec.class);
    }
    throw DruidException.forPersona(DruidException.Persona.USER)
                        .ofCategory(DruidException.Category.INVALID_INPUT)
                        .build("Unknown transformSpec type[%s].", type);
  }
}
