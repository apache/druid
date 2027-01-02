/*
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

import {
  codeFolding,
  foldInside,
  foldNodeProp,
  indentNodeProp,
  LanguageSupport,
  LRLanguage,
  syntaxTree,
} from '@codemirror/language';
import type { EditorState } from '@codemirror/state';
import type { EditorView } from '@codemirror/view';
import { styleTags, tags } from '@lezer/highlight';

import { makeCompletionSource } from '../components/code-editor/completion-source';
import { getHjsonCompletions } from '../editor-completions/hjson-completions';
import type { JsonCompletionRule } from '../utils';

import { parser } from './hjson.parser';

export const hjsonLanguage = LRLanguage.define({
  name: 'hjson',
  parser: parser.configure({
    props: [
      styleTags({
        // The keys (quoted or not) are styled as a whole, including any escapes
        'PropertyName PropertyName/String PropertyName/String/Escape PropertyName/String/InvalidEscape':
          tags.propertyName,
        'String MultilineString QuotelessString': tags.string,
        'Escape': tags.escape,
        'InvalidEscape': tags.invalid,
        'Number': tags.number,
        // Not styled (tags.null would be, as a keyword)
        'True False': tags.bool,
        'Null': tags.literal,
        'LineComment': tags.lineComment,
        'BlockComment': tags.blockComment,
        '{ }': tags.brace,
        '[ ]': tags.squareBracket,
        ', :': tags.separator,
      }),
      // A new line keeps the indentation of the line before (rather than indenting inside brackets)
      indentNodeProp.add({ 'Document Object Array': () => null }),
      // An object or an array folds to what is between its brackets: `{…}` or `[…]`
      foldNodeProp.add({ 'Object Array': foldInside }),
    ],
  }),
  languageData: {
    commentTokens: { line: '//', block: { open: '/*', close: '*/' } },
    // Keys and values can contain - (like mv-filtered) and $ (letters, digits and _ are word characters anyway)
    wordChars: '$-',
  },
});

// The tokens of an object or an array that are not one of its properties or items
const NOT_AN_ENTRY = new Set(['{', '}', '[', ']', ',', 'LineComment', 'BlockComment', '⚠']);

/**
 * Describes the object or array folded at the given range (which starts right after its opening bracket), like
 * `… 12 keys` or `… 30 items`. Just `…` when the range is not the inside of an object or an array.
 */
export function hjsonFoldSummary(state: EditorState, range: { from: number; to: number }): string {
  const node = syntaxTree(state).resolveInner(range.from, -1).parent;
  if (!node || (node.name !== 'Object' && node.name !== 'Array') || node.from !== range.from - 1) {
    return '…';
  }

  let count = 0;
  for (let child = node.firstChild; child; child = child.nextSibling) {
    if (!NOT_AN_ENTRY.has(child.name)) count++;
  }

  const noun = node.name === 'Object' ? 'key' : 'item';
  return `… ${count} ${noun}${count === 1 ? '' : 's'}`;
}

function foldPlaceholder(_view: EditorView, onclick: (event: Event) => void, summary: string) {
  const element = document.createElement('span');
  element.className = 'cm-foldPlaceholder';
  element.textContent = summary;
  element.title = 'Unfold';
  element.setAttribute('aria-label', `folded: ${summary}`);
  element.onclick = onclick;
  return element;
}

// Folded objects and arrays show how many keys or items they hide (only seen in editors that can fold)
const hjsonFolding = codeFolding({
  preparePlaceholder: hjsonFoldSummary,
  placeholderDOM: foldPlaceholder,
});

const plainHjson = new LanguageSupport(hjsonLanguage, hjsonFolding);
const hjsonWithCompletions = new WeakMap<JsonCompletionRule[], LanguageSupport>();

export interface HjsonOptions {
  /** The rules for the property and value completions */
  jsonCompletions?: JsonCompletionRule[];
}

/**
 * Hjson support for a CodeEditor: highlighting and, given jsonCompletions, completions. The same options always give
 * the same LanguageSupport so that it can be created while rendering.
 */
export function hjson({ jsonCompletions }: HjsonOptions = {}): LanguageSupport {
  if (!jsonCompletions) return plainHjson;
  let support = hjsonWithCompletions.get(jsonCompletions);
  if (!support) {
    support = new LanguageSupport(hjsonLanguage, [
      hjsonFolding,
      hjsonLanguage.data.of({
        autocomplete: makeCompletionSource((context, word) =>
          getHjsonCompletions(context, word, jsonCompletions),
        ),
      }),
    ]);
    hjsonWithCompletions.set(jsonCompletions, support);
  }
  return support;
}
