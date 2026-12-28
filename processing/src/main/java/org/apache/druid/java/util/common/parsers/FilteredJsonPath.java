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

package org.apache.druid.java.util.common.parsers;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.Filter;
import com.jayway.jsonpath.InvalidPathException;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Predicate;
import com.jayway.jsonpath.spi.json.JacksonJsonNodeJsonProvider;
import com.jayway.jsonpath.spi.json.JsonProvider;
import org.apache.druid.data.input.impl.FastJacksonJsonNodeJsonProvider;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntFunction;

/**
 * Druid preserves missing fields as nulls in a projection. JsonPath needs the distinction between
 * a missing field and an explicit null for a predicate like {@code [?(@.isbn)]}. Use Jackson for
 * existence tests and Druid for values, including comparisons in the same predicate.
 */
final class FilteredJsonPath
{
  // A null field is present, but cannot itself serve as the parent of a filter. A real null
  // element in an array must still be a candidate for e.g. [?(!@.id)].
  private static final NullNode NULL_FIELD = new NullNode()
  {
  };

  private final Configuration original;
  private final Configuration predicates;
  private final Configuration projections;

  private FilteredJsonPath(final Configuration configuration)
  {
    original = configuration;
    predicates = configuration.jsonProvider(new PredicateProvider());
    projections = configuration.jsonProvider(new ProjectionProvider(configuration.jsonProvider()));
  }

  @Nullable
  static Function<JsonNode, Object> compileIfNeeded(final String expression, final Configuration configuration)
  {
    final Expression path = new FilteredJsonPath(configuration).compile(expression.trim(), false);
    return path.checksPresence ? node -> path.read.apply(node, node) : null;
  }

  private record Expression(boolean checksPresence, BiFunction<Object, Object, Object> read)
  {
  }

  private record Condition(boolean checksPresence, Predicate predicate)
  {
  }

  private Expression compile(final String input, final boolean comparison)
  {
    final boolean local = input.startsWith("@");
    final String expr = local || input.startsWith("$") ? input : "$." + input;
    final StringBuilder out = new StringBuilder();
    final List<Predicate> filters = new ArrayList<>();
    final List<Expression> arguments = new ArrayList<>();
    boolean checksPresence = false;
    boolean selectsItems = false;
    boolean countItems = false;
    int last = 0;

    for (int i = 1; i < expr.length(); i++) {
      final char c = expr.charAt(i);
      if (c == '[') {
        final int end = closingIndex(expr, i);
        if (expr.charAt(skipSpaces(expr, i + 1)) == '?') {
          final boolean scan = expr.startsWith("..", i - 2) && end + 1 < expr.length();
          final Condition condition = condition(expr.substring(i, end + 1), scan);
          checksPresence |= condition.checksPresence;
          selectsItems = condition.checksPresence && end + 1 == expr.length();
          out.append(expr, last, i).append("[?]");
          last = end + 1;
          filters.add(condition.predicate);
        }
        i = end;
      } else if (c == '(') {
        final int end = closingIndex(expr, i);
        final int dot = expr.lastIndexOf('.', i);
        final String name = expr.substring(dot + 1, i);
        if ("length".equals(name) || "size".equals(name)) {
          // These functions re-evaluate their argument against the current object. When counting
          // directly on the document there are no outer projection positions to preserve.
          final String arg = expr.substring(i + 1, end).trim();
          if (arg.indexOf('?') >= 0 && (arg.startsWith("$") || arg.startsWith("@"))) {
            final boolean filtered = compile(arg, false).checksPresence;
            checksPresence |= filtered;
            countItems = filtered && dot == 1;
          }
        } else if (!expr.startsWith("$..")) {
          // JsonPath binds [?] only in the outer path. For example, turn an expression like
          // $.sum($.book[?(@.isbn)].price) into $[0].sum($[1]). A leading recursive scan
          // supplies its own argument to the final function and must retain its position.
          for (int j = i + 1; j < end; j++) {
            final char ch = expr.charAt(j);
            if (isLiteral(expr, j) || "([{".indexOf(ch) >= 0) {
              j = closingIndex(expr, j);
            } else if (ch == '$' || ch == '@') {
              final int stop = pathEnd(expr, j, true);
              final Expression argument = compile(expr.substring(j, stop).trim(), false);
              arguments.add(argument);
              checksPresence |= argument.checksPresence;
              out.append(expr, last, j).append("$[").append(arguments.size()).append(']');
              last = stop;
              j = stop - 1;
            }
          }
        }
        i = end;
      }
    }

    out.append(expr, last, expr.length());
    final boolean bind = !arguments.isEmpty() || (local && expr.indexOf('$') >= 0);
    if (bind) {
      out.insert(1, "[0]");
    }
    final JsonPath path = JsonPath.compile(out.toString(), filters.toArray(Predicate[]::new));
    final boolean collection = comparison && selectsItems;
    final Configuration config;
    if (collection || countItems) {
      config = predicates;
    } else {
      config = checksPresence || bind ? projections : original;
    }
    return new Expression(checksPresence, (item, root) -> {
      final Object current = local ? item : root;
      final Object data = bind
                          ? new Arguments(root, i -> i == 0 ? current : arguments.get(i - 1).read.apply(root, root))
                          : current;
      try {
        return path.read(data == null ? NullNode.getInstance() : data, config);
      }
      catch (InvalidPathException e) {
        // An explicit null cannot be filtered. An alternative in the same predicate may still match.
        if (collection) {
          return null;
        }
        throw e;
      }
    });
  }

  private Condition condition(final String expr, final boolean scan)
  {
    final Filter originalFilter = Filter.parse(expr);
    // Plain comparisons can run in the original context, retaining JsonPath's cache for root
    // references. Only nested paths and function calls need separate operands.
    final boolean complex = expr.indexOf('[', 1) >= 0 || expr.contains("()");
    boolean directComparison = false;
    final List<Expression> values = new ArrayList<>();
    final StringBuilder out = new StringBuilder();
    boolean checksPresence = false;
    int last = 0;
    for (int i = 0; i < expr.length(); i++) {
      final char c = expr.charAt(i);
      if (isLiteral(expr, i)) {
        i = closingIndex(expr, i);
      } else if (c == '@' || c == '$') {
        final int end = pathEnd(expr, i, false);
        if ("(!&|".indexOf(previous(expr, i)) >= 0 && ")&|".indexOf(expr.charAt(skipSpaces(expr, end))) >= 0) {
          checksPresence = true;
        } else if (!complex) {
          directComparison = true;
        } else {
          // Keep bare paths for Jackson. Bind comparison operands by position, so two different
          // conditions on the same list remain independent even if one is short-circuited.
          final Expression value = compile(expr.substring(i, end), true);
          out.append(expr, last, i).append("$[").append(values.size()).append(']');
          values.add(value);
          checksPresence |= value.checksPresence;
          last = end;
        }
        i = end - 1;
      }
    }
    if (!checksPresence) {
      return new Condition(false, ctx -> ctx.root() instanceof Arguments args
                                        ? originalFilter.apply(new Context(ctx.item(), args.root, ctx.configuration()))
                                        : originalFilter.apply(ctx));
    }

    final boolean useOriginalContext = directComparison;
    final Filter filter = values.isEmpty()
                          ? originalFilter
                          : Filter.parse(out.append(expr, last, expr.length()).toString());
    return new Condition(true, ctx -> {
      // A recursive scan already visits the array elements individually.
      if (isPlaceholder(ctx.item()) || (scan && predicates.jsonProvider().isArray(ctx.item()))) {
        return false;
      }
      final Object root = ctx.root() instanceof Arguments args ? args.root : ctx.root();
      if (useOriginalContext) {
        return ctx.configuration() == projections && ctx.root() == root
               ? filter.apply(ctx)
               : filter.apply(new Context(ctx.item(), root, projections));
      }
      final Object bound = values.isEmpty()
                           ? root
                           : new Arguments(root, i -> values.get(i).read.apply(ctx.item(), root));
      return filter.apply(new Context(ctx.item(), bound, predicates));
    });
  }

  private static boolean isPlaceholder(@Nullable final Object obj)
  {
    return obj instanceof MissingNode || obj == NULL_FIELD;
  }

  private static int pathEnd(final String expr, final int start, final boolean argument)
  {
    final String delimiters = argument ? ",)" : ")&|=~!<> ";
    int end = start + 1;
    while (end < expr.length() && delimiters.indexOf(expr.charAt(end)) < 0) {
      final char c = expr.charAt(end);
      end = c == '[' || c == '(' ? closingIndex(expr, end) + 1 : end + 1;
    }
    return end;
  }

  private static int skipSpaces(final String expr, int i)
  {
    while (i < expr.length() && Character.isWhitespace(expr.charAt(i))) {
      i++;
    }
    return i;
  }

  private static char previous(final String expr, int i)
  {
    while (i > 0 && Character.isWhitespace(expr.charAt(i - 1))) {
      i--;
    }
    return i == 0 ? 0 : expr.charAt(i - 1);
  }

  private static boolean isLiteral(final String expr, final int i)
  {
    final char c = expr.charAt(i);
    return c == '\'' || c == '"' || (c == '/' && previous(expr, i) == '~');
  }

  private static int closingIndex(final String expr, final int start)
  {
    final char open = expr.charAt(start);
    final char close = switch (open) {
      case '[' -> ']';
      case '(' -> ')';
      case '{' -> '}';
      default -> open;
    };
    for (int i = start + 1; i < expr.length(); i++) {
      final char c = expr.charAt(i);
      if (c == close) {
        return i;
      } else if (c == '\\') {
        i++;
      } else if (open != close && ("[({".indexOf(c) >= 0 || isLiteral(expr, i))) {
        i = closingIndex(expr, i);
      }
    }
    throw new InvalidPathException("Unclosed JsonPath expression");
  }

  private record Context(Object item, Object root, Configuration configuration) implements Predicate.PredicateContext
  {
    @Override
    public <T> T item(final Class<T> type)
    {
      return configuration.mappingProvider().map(item, type, configuration);
    }
  }

  // Only the compiled expression can address these slots. They never become keys in the input.
  private record Arguments(Object root, IntFunction<Object> value)
  {
    @Override
    public String toString()
    {
      return root.toString();
    }
  }

  private static class PredicateProvider extends JacksonJsonNodeJsonProvider
  {
    @Override
    public boolean isArray(final Object obj)
    {
      return obj instanceof Arguments || super.isArray(obj);
    }

    @Override
    public Object getArrayIndex(final Object obj, final int index)
    {
      return obj instanceof Arguments args ? args.value.apply(index) : super.getArrayIndex(obj, index);
    }
  }

  /**
   * Keep a missing parent distinct from a real null element in an array until the result is written.
   * In particular, $.absent[?(!@.id)] has no items on which to evaluate a predicate.
   */
  private static class ProjectionProvider extends FastJacksonJsonNodeJsonProvider
  {
    private final JsonProvider delegate;

    ProjectionProvider(final JsonProvider delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public boolean isMap(@Nullable final Object obj)
    {
      return isPlaceholder(obj) || (obj != null && super.isMap(obj));
    }

    @Override
    public Object getMapValue(final Object obj, final String key)
    {
      final JsonNode value = obj instanceof JsonNode node ? node.get(key) : null;
      if (value == null) {
        return MissingNode.getInstance();
      }
      return value.isNull() ? NULL_FIELD : unwrap(value);
    }

    @Override
    public Collection<String> getPropertyKeys(final Object obj)
    {
      return isPlaceholder(obj) ? List.of() : super.getPropertyKeys(obj);
    }

    @Override
    public int length(final Object obj)
    {
      return delegate.length(isPlaceholder(obj) ? null : obj);
    }

    @Override
    public boolean isArray(final Object obj)
    {
      return obj instanceof Arguments || super.isArray(obj);
    }

    @Override
    public Object getArrayIndex(final Object obj, final int index)
    {
      if (obj instanceof Arguments args) {
        return args.value.apply(index);
      }
      final Object value = super.getArrayIndex(obj, index);
      // A missing index is a placeholder during traversal. When JsonPath reads back the result
      // of an existence test it expects UNDEFINED for a missing property.
      if (value == null) {
        return MissingNode.getInstance();
      }
      return value instanceof MissingNode ? UNDEFINED : value;
    }

    @Override
    public Object unwrap(@Nullable final Object value)
    {
      return value == UNDEFINED || value instanceof MissingNode ? null : super.unwrap(value);
    }
  }
}
