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

package org.apache.druid.sql.calcite.external;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.data.input.impl.remote.RemoteInputSource;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Masks sensitive table-function literals in a copy of the original SQL, preserving its formatting.
 * <p>
 * Literals of sensitive parameters are masked as a whole. In the {@code inputSource} JSON of {@code EXTERN}, only the
 * credentials of the input source types in {@link #CREDENTIAL_MASKERS} are masked; other types are left as written.
 */
public class SqlSensitiveLiteralMasker
{
  private static final Logger LOG = new Logger(SqlSensitiveLiteralMasker.class);
  private static final Pattern LINE_ENDING = Pattern.compile("\\r\\n|[\\r\\n]");
  private static final String MASKED_VALUE = "<masked>";
  private static final String MASKED_LITERAL = "'" + MASKED_VALUE + "'";

  /**
   * How to mask the credentials of an input source in {@code EXTERN}, by input source type. Each function masks the
   * credentials in the given fields of the input source in place, and returns whether there were any.
   */
  private static final Map<String, Predicate<ObjectNode>> CREDENTIAL_MASKERS = Map.of(
      RemoteInputSource.TYPE_KEY, SqlSensitiveLiteralMasker::maskRemoteCredentials
  );

  /**
   * Fields of a remote input source's authentication that are not credentials. All others are masked, since extensions
   * can register authentication types with fields that are not known here.
   */
  private static final Set<String> NON_SENSITIVE_AUTHENTICATION_FIELDS = Set.of("type", "userName");

  /**
   * Stored in place of the SQL when the sensitive literals cannot be located in it.
   */
  static final String MASKED_SQL = "<SQL masked: sensitive arguments could not be located>";

  private SqlSensitiveLiteralMasker()
  {
  }

  /**
   * Returns the SQL with the sensitive literals of the validated query masked, or {@link #MASKED_SQL} if they cannot
   * be located, so that a masking failure neither fails the query nor stores the literals.
   */
  public static String mask(
      final String sql,
      final SqlNode validatedQuery,
      final SqlValidator validator,
      final ObjectMapper jsonMapper
  )
  {
    try {
      return maskOrThrow(sql, validatedQuery, validator, jsonMapper);
    }
    catch (RuntimeException e) {
      // The exception and the SQL may contain the sensitive literals, so neither is logged.
      LOG.warn("Unable to locate sensitive literals in SQL text; storing it fully masked");
      return MASKED_SQL;
    }
  }

  private static String maskOrThrow(
      final String sql,
      final SqlNode validatedQuery,
      final SqlValidator validator,
      final ObjectMapper jsonMapper
  )
  {
    final List<Replacement> replacements = new ArrayList<>();
    validatedQuery.accept(new SqlShuttle()
    {
      @Override
      public SqlNode visit(final SqlCall call)
      {
        if (!(call.getOperator() instanceof BaseUserDefinedTableMacro macro)) {
          return super.visit(call);
        }

        // EXTERN is matched by name, since EXTEND replaces the operator of the call with one that only shares its name
        // and parameters.
        final boolean isExternFunction = ExternalOperatorConversion.FUNCTION_NAME.equals(macro.getName());
        final List<FunctionParameter> parameters = macro.getParameters();
        List<SqlNode> operands = null;
        for (int i = 0; i < parameters.size(); i++) {
          final FunctionParameter parameter = parameters.get(i);

          // in case of REMOTE(password => xxx)
          final boolean isSensitiveParameter = parameter instanceof FunctionParameterImpl druidParameter && druidParameter.isSensitive();

          // in case of EXTERN('{"type":"http"...}')
          final boolean isExternInputSource = isExternFunction && ExternalOperatorConversion.INPUT_SOURCE_PARAM.equals(parameter.getName());

          if (!isSensitiveParameter && !isExternInputSource) {
            continue;
          }

          if (operands == null) {
            // Use Calcite's permutation so named and positional arguments bind exactly as they do during validation.
            operands = new SqlCallBinding(validator, validator.getEmptyScope(), call).operands();
          }
          if (i >= operands.size()) {
            break;
          }

          final SqlNode literal = findLiteral(operands.get(i));
          if (literal == null || literal.getParserPosition().getLineNum() <= 0) {
            continue;
          }
          final String maskedLiteral = isSensitiveParameter ? MASKED_LITERAL : maskInputSource(literal, jsonMapper);
          if (maskedLiteral != null) {
            replacements.add(new Replacement(literal.getParserPosition(), maskedLiteral));
          }
        }
        return super.visit(call);
      }
    });

    if (replacements.isEmpty()) {
      return sql;
    }

    // Parser coordinates are one-based and the ending column is inclusive.
    final List<Integer> lineStarts = new ArrayList<>();
    lineStarts.add(0);
    final Matcher lineEndings = LINE_ENDING.matcher(sql);
    while (lineEndings.find()) {
      lineStarts.add(lineEndings.end());
    }

    // Find out text ranges we need to mask
    final NavigableMap<Integer, Range> ranges = new TreeMap<>();
    for (final Replacement replacement : replacements) {
      final SqlParserPos position = replacement.position();
      final int start = lineStarts.get(position.getLineNum() - 1) + position.getColumnNum() - 1;
      final int end = lineStarts.get(position.getEndLineNum() - 1) + position.getEndColumnNum();
      if (start < 0 || end > sql.length() || start >= end) {
        throw new IAE("Sensitive literal position is outside the SQL text");
      }
      // Binding can turn a dynamic parameter into a literal with the original question mark's position.
      if (sql.charAt(start) != '?') {
        ranges.put(start, new Range(end, replacement.text()));
      }
    }

    final StringBuilder masked = new StringBuilder(sql);
    for (final Map.Entry<Integer, Range> range : ranges.descendingMap().entrySet()) {
      masked.replace(range.getKey(), range.getValue().end(), range.getValue().text());
    }
    return masked.toString();
  }

  /**
   * Returns the input source as a SQL literal with its credentials masked, or null if it has none to mask and the
   * original literal should be kept.
   */
  @Nullable
  private static String maskInputSource(final SqlNode literal, final ObjectMapper jsonMapper)
  {
    try {
      final String json = SqlLiteral.unchain(literal).getValueAs(String.class);
      final JsonNode inputSource = jsonMapper.readTree(json);
      final List<MaskableInputSource> maskables = new ArrayList<>();
      findMaskableInputSources(inputSource, maskables);
      if (maskables.isEmpty()) {
        return null;
      }
      // The tree drops all but the last value of a repeated key, so a credential in an earlier one would go unnoticed.
      jsonMapper.reader().with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(json);

      boolean masked = false;
      for (final MaskableInputSource maskable : maskables) {
        masked |= maskable.masker().test(maskable.fields());
      }
      return masked ? "'" + StringUtils.replace(jsonMapper.writeValueAsString(inputSource), "'", "''") + "'" : null;
    }
    catch (JsonProcessingException e) {
      throw new IAE("Unable to read the input source");
    }
  }

  /**
   * Finds the input sources that have a masker, including those nested in another input source. Besides
   * {@code {"type":"name",...}}, Jackson also accepts {@code ["name",{...}]}.
   */
  private static void findMaskableInputSources(final JsonNode node, final List<MaskableInputSource> maskables)
  {
    final JsonNode type = node.isArray() ? node.path(0) : node.path(InputSource.TYPE_PROPERTY);
    final JsonNode fields = node.isArray() ? node.path(1) : node;
    final Predicate<ObjectNode> masker = CREDENTIAL_MASKERS.get(type.asText());
    if (masker != null && fields instanceof ObjectNode objectFields) {
      maskables.add(new MaskableInputSource(objectFields, masker));
    }
    for (final JsonNode child : node) {
      findMaskableInputSources(child, maskables);
    }
  }

  private static boolean maskRemoteCredentials(final ObjectNode inputSource)
  {
    if (!(inputSource.path("connection") instanceof ObjectNode connection)) {
      return false;
    }
    if (!(connection.path("authentication") instanceof ObjectNode authentication)) {
      // Not the usual form, such as the array form described in findMaskableInputSources, so mask it as a whole.
      return maskField(connection, "authentication");
    }
    boolean masked = false;
    for (final Map.Entry<String, JsonNode> field : authentication.properties()) {
      if (!NON_SENSITIVE_AUTHENTICATION_FIELDS.contains(field.getKey())) {
        masked |= maskField(authentication, field.getKey());
      }
    }
    return masked;
  }

  /**
   * Masks the value of a field, whatever its type, and returns whether there was one.
   */
  private static boolean maskField(final ObjectNode node, final String name)
  {
    if (!node.hasNonNull(name)) {
      return false;
    }
    node.put(name, MASKED_VALUE);
    return true;
  }

  @Nullable
  private static SqlNode findLiteral(@Nullable final SqlNode operand)
  {
    if (operand instanceof SqlCall call && call.getKind() == SqlKind.CAST) {
      // Descend through casts, such as those added by type coercion, to find the literal's span and preserve the
      // surrounding SQL.
      return findLiteral(call.operand(0));
    }

    if ((operand instanceof SqlLiteral literal && literal.getValue() != null)
        || (operand != null && operand.getKind() == SqlKind.LITERAL_CHAIN)) {
      return operand;
    }
    return null;
  }

  /**
   * Fields of an input source, and the function that masks the credentials in them.
   */
  private record MaskableInputSource(ObjectNode fields, Predicate<ObjectNode> masker)
  {
  }

  /**
   * Text to put in place of the literal at a parser position.
   */
  private record Replacement(SqlParserPos position, String text)
  {
  }

  /**
   * Exclusive end offset of a span in the SQL, and the text to put in its place.
   */
  private record Range(int end, String text)
  {
  }
}
