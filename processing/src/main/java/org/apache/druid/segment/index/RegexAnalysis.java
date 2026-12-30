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

package org.apache.druid.segment.index;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Conservative structural analysis of a {@link Pattern}, evaluated under {@link Matcher#find()} semantics, for
 * {@link org.apache.druid.segment.index.semantic.RegexMatchIndexes} implementations. Any construct the analysis does
 * not fully understand yields no information.
 * <p>
 * The analysis reports two kinds of facts:
 * <ul>
 *   <li><b>Exact facts</b> ({@code get*Match}): the pattern matches exactly the values described, so an index may use
 *   the fact without running the pattern.</li>
 *   <li><b>Necessary facts</b> ({@code getRequired*}): every value the pattern matches has this property, but values
 *   with it may still not match. An index may use the fact only to narrow which values it checks, and must still run
 *   the pattern on them.</li>
 * </ul>
 * Each non-null fact holds on its own, and callers should use the strongest one available. Facts overlap: an exact
 * match or prefix match is also the required prefix, and a non-empty contains match is also a required literal.
 */
public final class RegexAnalysis
{
  private static final RegexAnalysis UNKNOWN = new RegexAnalysis(
      null,
      null,
      false,
      null,
      null,
      Collections.emptyList()
  );

  /**
   * Flags that do not change how literal characters and the {@code ^} and {@code \z} anchors match.
   */
  private static final int IGNORABLE_FLAGS =
      // UNICODE_CASE (also implied by UNICODE_CHARACTER_CLASS) matters only with CASE_INSENSITIVE, which is not
      // ignorable; analyzeLiteralFlag handles that pair
      Pattern.DOTALL | Pattern.UNIX_LINES | Pattern.UNICODE_CHARACTER_CLASS | Pattern.UNICODE_CASE;

  @Nullable
  private final String exactMatch;
  @Nullable
  private final String requiredPrefix;
  private final boolean prefixOnly;
  @Nullable
  private final String containsMatch;
  @Nullable
  private final String containsIgnoreCaseMatch;
  private final List<String> requiredLiterals;

  private RegexAnalysis(
      @Nullable String exactMatch,
      @Nullable String requiredPrefix,
      boolean prefixOnly,
      @Nullable String containsMatch,
      @Nullable String containsIgnoreCaseMatch,
      List<String> requiredLiterals
  )
  {
    this.exactMatch = exactMatch;
    this.requiredPrefix = requiredPrefix;
    this.prefixOnly = prefixOnly;
    this.containsMatch = containsMatch;
    this.containsIgnoreCaseMatch = containsIgnoreCaseMatch;
    this.requiredLiterals = requiredLiterals;
  }

  /**
   * Analyzes {@code pattern}, including its flags. Never returns null: a pattern the analysis does not fully understand
   * yields an analysis with no facts.
   */
  public static RegexAnalysis analyze(Pattern pattern)
  {
    final int flags = pattern.flags();
    if ((flags & Pattern.LITERAL) != 0) {
      return analyzeLiteralFlag(pattern.pattern(), flags & ~Pattern.LITERAL);
    }
    if ((flags & ~IGNORABLE_FLAGS) != 0) {
      return UNKNOWN;
    }
    final List<Atom> atoms = Parser.parse(pattern.pattern());
    if (atoms == null) {
      return UNKNOWN;
    }
    final String exactMatch = computeExactLiteral(atoms);
    if (exactMatch != null) {
      return new RegexAnalysis(exactMatch, exactMatch, false, null, null, Collections.emptyList());
    }
    final int prefixEnd = computePrefixEnd(atoms);
    final List<String> requiredLiterals = new ArrayList<>();
    if (prefixEnd > 1) {
      final StringBuilder prefix = new StringBuilder();
      for (int i = 1; i < prefixEnd; i++) {
        prefix.appendCodePoint(atoms.get(i).codePoint);
      }
      collectRequiredLiterals(atoms.subList(prefixEnd, atoms.size()), requiredLiterals);
      return new RegexAnalysis(
          null,
          prefix.toString(),
          computePrefixOnly(atoms, prefixEnd),
          null,
          null,
          requiredLiterals
      );
    }
    collectRequiredLiterals(atoms, requiredLiterals);
    return new RegexAnalysis(null, null, false, computeContainsLiteral(atoms), null, requiredLiterals);
  }

  /**
   * Exact fact: if non-null, the pattern matches exactly one value, this string.
   */
  @Nullable
  public String getExactMatch()
  {
    return exactMatch;
  }

  /**
   * Exact fact: if non-null, the pattern matches exactly the values that start with this string.
   */
  @Nullable
  public String getPrefixMatch()
  {
    return prefixOnly ? requiredPrefix : null;
  }

  /**
   * Exact fact: if non-null, the pattern matches exactly the values that contain this string. An empty string means
   * every value matches.
   */
  @Nullable
  public String getContainsMatch()
  {
    return containsMatch;
  }

  /**
   * Exact fact: if non-null, the pattern matches exactly the values that contain this string, ignoring case as
   * {@link Pattern#CASE_INSENSITIVE} with {@link Pattern#UNICODE_CASE} does. An empty string means every value matches.
   */
  @Nullable
  public String getContainsIgnoreCaseMatch()
  {
    return containsIgnoreCaseMatch;
  }

  /**
   * Necessary fact: if non-null, every value matched by the pattern starts with this string.
   */
  @Nullable
  public String getRequiredPrefix()
  {
    return requiredPrefix;
  }

  /**
   * Necessary fact: non-empty strings that every matched value contains, not including {@link #getRequiredPrefix()}.
   * May not list every such string; empty if none were found.
   */
  public List<String> getRequiredLiterals()
  {
    return requiredLiterals;
  }

  /**
   * A pattern compiled with {@link Pattern#LITERAL} matches values containing the pattern string, ignoring case if
   * compiled with {@link Pattern#CASE_INSENSITIVE} and {@link Pattern#UNICODE_CASE}.
   */
  private static RegexAnalysis analyzeLiteralFlag(String literal, int otherFlags)
  {
    final boolean ignoreCase = (otherFlags & Pattern.CASE_INSENSITIVE) != 0;
    // getContainsIgnoreCaseMatch promises UNICODE_CASE folding; CASE_INSENSITIVE alone folds only ASCII letters
    // (K would not match the Kelvin sign)
    if (ignoreCase && (otherFlags & Pattern.UNICODE_CASE) == 0) {
      return UNKNOWN;
    }
    if ((otherFlags & ~(IGNORABLE_FLAGS | Pattern.CASE_INSENSITIVE)) != 0) {
      return UNKNOWN;
    }
    int i = 0;
    while (i < literal.length()) {
      final int c = literal.codePointAt(i);
      if (Parser.isUnpairedSurrogate(c)) {
        return UNKNOWN;
      }
      i += Character.charCount(c);
    }
    if (ignoreCase) {
      return new RegexAnalysis(null, null, false, null, literal, Collections.emptyList());
    }
    final List<String> requiredLiterals = literal.isEmpty() ? Collections.emptyList() : List.of(literal);
    return new RegexAnalysis(null, null, false, literal, null, requiredLiterals);
  }

  /**
   * Returns the literal if the atoms are {@code ^ literal* \z}, with no quantifiers.
   */
  @Nullable
  private static String computeExactLiteral(List<Atom> atoms)
  {
    final int size = atoms.size();
    if (size < 2 || atoms.getFirst().kind != AtomKind.START || atoms.getLast().kind != AtomKind.END) {
      return null;
    }
    final StringBuilder sb = new StringBuilder();
    for (int i = 1; i < size - 1; i++) {
      final Atom atom = atoms.get(i);
      if (atom.kind != AtomKind.LITERAL || !atom.isExactlyOnce()) {
        return null;
      }
      sb.appendCodePoint(atom.codePoint);
    }
    return sb.toString();
  }

  /**
   * Returns the index one past the last atom of the literal prefix, for atoms {@code ^ literal literal ...}. Returns
   * 0 if the pattern is not anchored at the start, and 1 if it is anchored but has no literal prefix.
   */
  private static int computePrefixEnd(List<Atom> atoms)
  {
    if (atoms.isEmpty() || atoms.getFirst().kind != AtomKind.START) {
      return 0;
    }
    int i = 1;
    while (i < atoms.size() && atoms.get(i).kind == AtomKind.LITERAL && atoms.get(i).isExactlyOnce()) {
      i++;
    }
    return i;
  }

  /**
   * Under {@link Matcher#find()}, {@code ^prefix} followed only by atoms that can each match the empty string matches
   * exactly the values starting with {@code prefix}, such as {@code ^abc.*} or {@code ^abcd?}.
   */
  private static boolean computePrefixOnly(List<Atom> atoms, int prefixEnd)
  {
    for (int i = prefixEnd; i < atoms.size(); i++) {
      if (atoms.get(i).minRepeat != 0) {
        return false;
      }
    }
    return true;
  }

  /**
   * Under {@link Matcher#find()}, a pattern with no anchors that is a single run of literals, surrounded only by atoms
   * that can each match the empty string, matches exactly the values containing that run, such as {@code abc},
   * {@code .*abc.*}, or {@code x?abc}. Patterns with {@code ^} are excluded: {@code ^.*abc} requires {@code abc} to be
   * reachable from the start, which {@code .} cannot do across a line terminator without {@link Pattern#DOTALL}.
   */
  @Nullable
  private static String computeContainsLiteral(List<Atom> atoms)
  {
    int i = 0;
    while (i < atoms.size() && !isPlainLiteral(atoms.get(i))) {
      if (atoms.get(i).minRepeat != 0) {
        return null;
      }
      i++;
    }
    final StringBuilder literal = new StringBuilder();
    while (i < atoms.size() && isPlainLiteral(atoms.get(i))) {
      literal.appendCodePoint(atoms.get(i).codePoint);
      i++;
    }
    while (i < atoms.size()) {
      if (atoms.get(i).minRepeat != 0) {
        return null;
      }
      i++;
    }
    return literal.toString();
  }

  /**
   * Collects runs of literals that every match must contain. A literal repeated at least once ends the run after one
   * copy, since more copies may follow. Required groups with a single alternative contribute their own runs;
   * optional groups and groups with alternation contribute nothing.
   */
  private static void collectRequiredLiterals(List<Atom> atoms, List<String> out)
  {
    final StringBuilder run = new StringBuilder();
    for (Atom atom : atoms) {
      if (atom.kind == AtomKind.LITERAL && atom.minRepeat >= 1) {
        run.appendCodePoint(atom.codePoint);
        if (!atom.isExactlyOnce()) {
          flushRun(run, out);
        }
      } else {
        flushRun(run, out);
        if (atom.kind == AtomKind.GROUP && atom.minRepeat >= 1 && atom.alternatives.size() == 1) {
          collectRequiredLiterals(atom.alternatives.getFirst(), out);
        }
      }
    }
    flushRun(run, out);
  }

  private static void flushRun(StringBuilder run, List<String> out)
  {
    if (!run.isEmpty()) {
      out.add(run.toString());
      run.setLength(0);
    }
  }

  private static boolean isPlainLiteral(Atom atom)
  {
    return atom.kind == AtomKind.LITERAL && atom.isExactlyOnce();
  }

  enum AtomKind
  {
    /**
     * A single literal code point.
     */
    LITERAL,
    /**
     * Start of input: {@code ^} (without {@link Pattern#MULTILINE}) or {@code \A}.
     */
    START,
    /**
     * End of input: {@code \z}.
     */
    END,
    /**
     * Any construct that matches something other than a known literal, such as {@code .}, {@code $}, or {@code \d}.
     */
    OPAQUE,
    /**
     * A capturing {@code (...)}, non-capturing {@code (?:...)}, or atomic {@code (?>...)} group, with one or more
     * alternatives. An atomic group can only match a subset of the strings its non-atomic form matches, so facts that
     * every match must satisfy are also true of the atomic form.
     */
    GROUP
  }

  static final class Atom
  {
    final AtomKind kind;
    final int codePoint;
    final int minRepeat;
    final int maxRepeat;
    /**
     * Alternatives of a {@link AtomKind#GROUP}, or null for other kinds.
     */
    @Nullable
    final List<List<Atom>> alternatives;

    Atom(AtomKind kind, int codePoint, int minRepeat, int maxRepeat, @Nullable List<List<Atom>> alternatives)
    {
      this.kind = kind;
      this.codePoint = codePoint;
      this.minRepeat = minRepeat;
      this.maxRepeat = maxRepeat;
      this.alternatives = alternatives;
    }

    static Atom of(AtomKind kind, int codePoint)
    {
      return new Atom(kind, codePoint, 1, 1, null);
    }

    static Atom group(List<List<Atom>> alternatives)
    {
      return new Atom(AtomKind.GROUP, 0, 1, 1, alternatives);
    }

    Atom withRepeat(int min, int max)
    {
      return new Atom(kind, codePoint, min, max, alternatives);
    }

    boolean isExactlyOnce()
    {
      return minRepeat == 1 && maxRepeat == 1;
    }

    @Override
    public boolean equals(Object o)
    {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      final Atom atom = (Atom) o;
      return codePoint == atom.codePoint
             && minRepeat == atom.minRepeat
             && maxRepeat == atom.maxRepeat
             && kind == atom.kind
             && Objects.equals(alternatives, atom.alternatives);
    }

    @Override
    public int hashCode()
    {
      return Objects.hash(kind, codePoint, minRepeat, maxRepeat, alternatives);
    }

    @Override
    public String toString()
    {
      return kind
             + (kind == AtomKind.LITERAL ? "(" + new String(Character.toChars(codePoint)) + ")" : "")
             + (kind == AtomKind.GROUP ? String.valueOf(alternatives) : "")
             + (isExactlyOnce() ? "" : "{" + minRepeat + "," + maxRepeat + "}");
    }
  }

  /**
   * Parses a pattern into a sequence of {@link Atom}. Returns null for any construct it does not support, including
   * top-level alternation, lookarounds, inline flags, named groups, and backreferences.
   */
  static final class Parser
  {
    static final int UNBOUNDED = Integer.MAX_VALUE;

    private final String regex;
    private int pos;

    private Parser(String regex)
    {
      this.regex = regex;
    }

    @Nullable
    static List<Atom> parse(String regex)
    {
      final Parser parser = new Parser(regex);
      final List<Atom> atoms = parser.parseSequence(false);
      return atoms != null && parser.pos == regex.length() ? atoms : null;
    }

    /**
     * {@link String#codePointAt} returns a surrogate only when it is unpaired. Unpaired surrogates have no UTF-8
     * encoding, so they cannot be part of a literal used for dictionary lookups.
     */
    static boolean isUnpairedSurrogate(int codePoint)
    {
      return codePoint <= Character.MAX_VALUE && Character.isSurrogate((char) codePoint);
    }

    /**
     * Parses atoms until the end of the pattern or, inside a group, until an unconsumed {@code |} or {@code )}.
     */
    @Nullable
    private List<Atom> parseSequence(boolean inGroup)
    {
      final List<Atom> atoms = new ArrayList<>();
      while (pos < regex.length()) {
        final int c = regex.codePointAt(pos);
        if (c == '|' || c == ')') {
          return inGroup ? atoms : null;
        }
        if (c == '\\' && regex.startsWith("Q", pos + 1)) {
          if (!parseQuoted(atoms)) {
            return null;
          }
          continue;
        }

        final Atom atom = parseAtom();
        if (atom == null) {
          return null;
        }
        final Atom quantified = parseQuantifier(atom);
        if (quantified == null) {
          return null;
        }
        atoms.add(quantified);
      }
      return atoms;
    }

    /**
     * Parses {@code \Q...\E} (or {@code \Q...} to the end) into literal atoms. A quantifier directly after the quoted
     * section applies only to its last character, matching {@link Pattern} behavior. A quantifier after an empty quoted
     * section is not supported, because it applies to the preceding atom, which may already be quantified, such as
     * {@code a{1}\Q\E?}. Returns false if the quoted section, or a quantifier after it, is not supported.
     */
    private boolean parseQuoted(List<Atom> atoms)
    {
      pos += 2;
      final int sizeBefore = atoms.size();
      final int end = regex.indexOf("\\E", pos);
      final int quotedEnd = end < 0 ? regex.length() : end;
      while (pos < quotedEnd) {
        final int c = regex.codePointAt(pos);
        if (isUnpairedSurrogate(c)) {
          return false;
        }
        atoms.add(Atom.of(AtomKind.LITERAL, c));
        pos += Character.charCount(c);
      }
      pos = end < 0 ? regex.length() : end + 2;
      if (pos < regex.length() && isQuantifierStart(regex.charAt(pos))) {
        if (atoms.size() == sizeBefore) {
          return false;
        }
        final Atom last = atoms.removeLast();
        final Atom quantified = parseQuantifier(last);
        if (quantified == null) {
          return false;
        }
        atoms.add(quantified);
      }
      return true;
    }

    @Nullable
    private Atom parseAtom()
    {
      final int c = regex.codePointAt(pos);
      pos += Character.charCount(c);
      return switch (c) {
        case '^' -> Atom.of(AtomKind.START, 0);
        case '.', '$' -> Atom.of(AtomKind.OPAQUE, 0);
        case '\\' -> parseEscape();
        case '(' -> parseGroup();
        case '[' -> skipCharClass() ? Atom.of(AtomKind.OPAQUE, 0) : null;
        case ']', '{', '}', '*', '+', '?' -> null;
        default -> isUnpairedSurrogate(c) ? null : Atom.of(AtomKind.LITERAL, c);
      };
    }

    @Nullable
    private Atom parseEscape()
    {
      if (pos >= regex.length()) {
        return null;
      }
      final int c = regex.codePointAt(pos);
      pos += Character.charCount(c);
      return switch (c) {
        case 'A' -> Atom.of(AtomKind.START, 0);
        case 'z' -> Atom.of(AtomKind.END, 0);
        case 't' -> Atom.of(AtomKind.LITERAL, '\t');
        case 'n' -> Atom.of(AtomKind.LITERAL, '\n');
        case 'r' -> Atom.of(AtomKind.LITERAL, '\r');
        case 'f' -> Atom.of(AtomKind.LITERAL, '\f');
        case 'a' -> Atom.of(AtomKind.LITERAL, '\u0007');
        case 'e' -> Atom.of(AtomKind.LITERAL, '\u001B');
        case 'd', 'D', 's', 'S', 'w', 'W', 'h', 'H', 'v', 'V' -> Atom.of(AtomKind.OPAQUE, 0);
        case 'u' -> parseHexLiteral(4);
        case 'x' -> regex.startsWith("{", pos) ? parseBracedHexLiteral() : parseHexLiteral(2);
        default -> {
          if (c < 128 && !Character.isLetterOrDigit(c)) {
            // escaped ASCII punctuation is always a literal
            yield Atom.of(AtomKind.LITERAL, c);
          }
          yield null;
        }
      };
    }

    @Nullable
    private Atom parseHexLiteral(int digits)
    {
      if (pos + digits > regex.length()) {
        return null;
      }
      int value = 0;
      for (int i = 0; i < digits; i++) {
        final int digit = Character.digit(regex.charAt(pos + i), 16);
        if (digit < 0) {
          return null;
        }
        value = value * 16 + digit;
      }
      pos += digits;
      if (Character.isSurrogate((char) value)) {
        // a surrogate pair written as two \\u escapes is not supported
        return null;
      }
      return Atom.of(AtomKind.LITERAL, value);
    }

    /**
     * Parses the code point of {@code \x{h...h}}, after the {@code \x}.
     */
    @Nullable
    private Atom parseBracedHexLiteral()
    {
      final int close = regex.indexOf('}', pos);
      if (close < 0 || close == pos + 1 || close - pos - 1 > 8) {
        return null;
      }
      long value = 0;
      for (int i = pos + 1; i < close; i++) {
        final int digit = Character.digit(regex.charAt(i), 16);
        if (digit < 0) {
          return null;
        }
        value = value * 16 + digit;
      }
      pos = close + 1;
      if (value > Character.MAX_CODE_POINT || isUnpairedSurrogate((int) value)) {
        return null;
      }
      return Atom.of(AtomKind.LITERAL, (int) value);
    }

    /**
     * Parses a group after its opening {@code (}. Supports capturing, {@code (?:...)}, and {@code (?>...)} groups.
     */
    @Nullable
    private Atom parseGroup()
    {
      if (regex.startsWith("?", pos)) {
        if (regex.startsWith("?:", pos) || regex.startsWith("?>", pos)) {
          pos += 2;
        } else {
          // lookarounds, inline flags, and named groups
          return null;
        }
      }
      final List<List<Atom>> alternatives = new ArrayList<>();
      while (true) {
        final List<Atom> alternative = parseSequence(true);
        if (alternative == null || pos >= regex.length()) {
          return null;
        }
        alternatives.add(alternative);
        final char c = regex.charAt(pos++);
        if (c == ')') {
          return Atom.group(alternatives);
        }
        // otherwise c is '|', so parse the next alternative
      }
    }

    /**
     * Skips a character class after its opening {@code [}, including nested classes and intersections. A class matches
     * exactly one character, so its contents do not matter to the analysis. Returns false for an unclosed class, a
     * {@code ]} directly after the opening bracket (whose meaning depends on position), and {@code \Q} or
     * {@code \c} inside the class.
     */
    private boolean skipCharClass()
    {
      int depth = 1;
      boolean atStart = true;
      while (pos < regex.length()) {
        final char c = regex.charAt(pos);
        if (atStart && c == '^') {
          pos++;
          atStart = false;
          if (pos < regex.length() && regex.charAt(pos) == ']') {
            return false;
          }
          continue;
        }
        if (atStart && c == ']') {
          return false;
        }
        atStart = false;
        if (c == '\\') {
          if (pos + 1 >= regex.length() || regex.charAt(pos + 1) == 'Q' || regex.charAt(pos + 1) == 'c') {
            // \Q quotes up to \E, and \cX consumes the bracket that may follow it
            return false;
          }
          pos += 2;
        } else if (c == '[') {
          depth++;
          pos++;
          atStart = true;
        } else if (c == ']') {
          pos++;
          if (--depth == 0) {
            return true;
          }
        } else {
          pos++;
        }
      }
      return false;
    }

    /**
     * Applies a quantifier following {@code atom}, if any. Returns null if the quantifier is malformed or applies to
     * an anchor.
     */
    @Nullable
    private Atom parseQuantifier(Atom atom)
    {
      if (pos >= regex.length() || !isQuantifierStart(regex.charAt(pos))) {
        return atom;
      }
      if (atom.kind == AtomKind.START || atom.kind == AtomKind.END || !atom.isExactlyOnce()) {
        return null;
      }
      final char q = regex.charAt(pos++);
      final int min;
      final int max;
      switch (q) {
        case '*':
          min = 0;
          max = UNBOUNDED;
          break;
        case '+':
          min = 1;
          max = UNBOUNDED;
          break;
        case '?':
          min = 0;
          max = 1;
          break;
        default:
          final int close = regex.indexOf('}', pos);
          if (close < 0) {
            return null;
          }
          final String body = regex.substring(pos, close);
          pos = close + 1;
          final int comma = body.indexOf(',');
          try {
            if (comma < 0) {
              min = Integer.parseInt(body);
              max = min;
            } else {
              min = Integer.parseInt(body.substring(0, comma));
              final String maxString = body.substring(comma + 1);
              max = maxString.isEmpty() ? UNBOUNDED : Integer.parseInt(maxString);
            }
          }
          catch (NumberFormatException e) {
            return null;
          }
          if (min < 0 || max < min) {
            return null;
          }
      }
      if (pos < regex.length()) {
        if (regex.charAt(pos) == '?') {
          // lazy quantifiers do not change which strings match under find()
          pos++;
        } else if (regex.charAt(pos) == '+') {
          // possessive quantifiers can prevent matches, e.g. a*+a never matches
          return null;
        }
      }
      return atom.withRepeat(min, max);
    }

    private static boolean isQuantifierStart(char c)
    {
      return c == '*' || c == '+' || c == '?' || c == '{';
    }
  }
}
