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

import { undo } from '@codemirror/commands';
import { foldable, foldedRanges, foldEffect, unfoldAll } from '@codemirror/language';
import { openSearchPanel } from '@codemirror/search';
import type { EditorView } from '@codemirror/view';
import { act, fireEvent, render, screen } from '@testing-library/react';
import { createRef } from 'react';

import { hjson } from '../../editor-languages/hjson';

import { CodeEditor, collapseAll, forgetEditorState } from './code-editor';

const SPEC = JSON.stringify(
  {
    type: 'index_parallel',
    spec: {
      dataSchema: {
        dataSource: 'wikipedia',
        dimensionsSpec: { dimensions: ['page', 'user', 'channel'] },
      },
      ioConfig: { type: 'index_parallel' },
    },
  },
  undefined,
  2,
);

function foldedTexts(view: EditorView): string[] {
  const texts: string[] = [];
  foldedRanges(view.state).between(0, view.state.doc.length, (from, to) => {
    texts.push(view.state.sliceDoc(from, to).replace(/\s+/g, ' ').trim());
  });
  return texts;
}

function lineStartingWith(view: EditorView, prefix: string) {
  for (let n = 1; n <= view.state.doc.lines; n++) {
    const line = view.state.doc.line(n);
    if (line.text.trimStart().startsWith(prefix)) return line;
  }
  throw new Error(`no line starts with ${prefix}`);
}

describe('CodeEditor', () => {
  describe('folding', () => {
    function mount(showFoldGutter: boolean) {
      const ref = createRef<EditorView | undefined>();
      const rendered = render(
        <CodeEditor
          ref={ref}
          value={SPEC}
          language={hjson()}
          readOnly
          showFoldGutter={showFoldGutter}
        />,
      );
      return { view: ref.current!, ...rendered };
    }

    it('folds an object or an array to what is between its brackets', () => {
      const { view, unmount } = mount(true);

      const dimensions = lineStartingWith(view, '"dimensions"');
      const range = foldable(view.state, dimensions.from, dimensions.to)!;
      expect(view.state.sliceDoc(range.from - 1, range.to + 1)).toMatch(/^\[\s+"page",.*\]$/s);

      const dataSchema = lineStartingWith(view, '"dataSchema"');
      expect(foldable(view.state, dataSchema.from, dataSchema.to)).not.toBeNull();
      const type = lineStartingWith(view, '"type"');
      expect(foldable(view.state, type.from, type.to)).toBeNull();
      unmount();
    });

    it('shows a fold gutter only when asked to', () => {
      const withGutter = mount(true);
      expect(withGutter.container.querySelector('.cm-foldGutter')).not.toBeNull();
      withGutter.unmount();

      const withoutGutter = mount(false);
      expect(withoutGutter.container.querySelector('.cm-foldGutter')).toBeNull();
      withoutGutter.unmount();
    });

    it('summarizes what a folded object or array hides', () => {
      const { view, container, unmount } = mount(true);

      function foldAndRead(prefix: string): string[] {
        act(() => {
          unfoldAll(view);
          const line = lineStartingWith(view, prefix);
          view.dispatch({ effects: foldEffect.of(foldable(view.state, line.from, line.to)!) });
        });
        return [...container.querySelectorAll('.cm-foldPlaceholder')].map(e => e.textContent);
      }

      expect(foldAndRead('"dimensions"')).toEqual(['… 3 items']);
      expect(foldAndRead('"dataSchema"')).toEqual(['… 2 keys']);
      expect(foldAndRead('"ioConfig"')).toEqual(['… 1 key']);
      expect(view.state.doc.toString()).toEqual(SPEC);
      unmount();
    });

    it('collapses everything but the outer object and keeps the full text', () => {
      const { view, unmount } = mount(true);

      act(() => {
        expect(collapseAll(view)).toBe(true);
      });
      // Every block but the outer object, so that unfolding one shows its children folded
      expect(foldedTexts(view).sort()).toEqual([
        '"dataSchema": { "dataSource": "wikipedia", "dimensionsSpec": { "dimensions": [ "page", "user", "channel" ] } }, "ioConfig": { "type": "index_parallel" }',
        '"dataSource": "wikipedia", "dimensionsSpec": { "dimensions": [ "page", "user", "channel" ] }',
        '"dimensions": [ "page", "user", "channel" ]',
        '"page", "user", "channel"',
        '"type": "index_parallel"',
      ]);
      // Folding only changes what is shown
      expect(view.state.doc.toString()).toEqual(SPEC);

      act(() => {
        unfoldAll(view);
      });
      expect(foldedTexts(view)).toEqual([]);
      unmount();
    });
  });

  it('remembers the undo history between mounts until it is forgotten', () => {
    function mount(value: string) {
      const ref = createRef<EditorView | undefined>();
      const rendered = render(
        <CodeEditor ref={ref} value={value} onChange={() => {}} stateCacheId="spec" />,
      );
      return { view: ref.current!, unmount: rendered.unmount };
    }

    const first = mount('SELECT 1');
    first.view.dispatch({ changes: { from: 7, to: 8, insert: '2' }, userEvent: 'input' });
    first.unmount();

    const second = mount('SELECT 2');
    expect(undo(second.view)).toBe(true);
    expect(second.view.state.doc.toString()).toEqual('SELECT 1');
    second.unmount();

    forgetEditorState('spec');
    const third = mount('SELECT 2');
    expect(undo(third.view)).toBe(false);
    third.unmount();
  });

  it('finds and replaces with the search panel', () => {
    const ref = createRef<EditorView | undefined>();
    const onChange = jest.fn();
    const { unmount } = render(<CodeEditor ref={ref} value="foo bar foo" onChange={onChange} />);
    const view = ref.current!;

    act(() => {
      openSearchPanel(view);
    });
    const searchField = screen.getByLabelText<HTMLInputElement>('Find');
    expect(document.activeElement).toBe(searchField);

    fireEvent.change(searchField, { target: { value: 'foo' } });
    fireEvent.keyDown(searchField, { key: 'Enter', keyCode: 13 });
    expect(view.state.selection.main).toMatchObject({ from: 0, to: 3 });
    fireEvent.keyDown(searchField, { key: 'Enter', keyCode: 13 });
    expect(view.state.selection.main).toMatchObject({ from: 8, to: 11 });

    fireEvent.change(screen.getByLabelText('Replace'), { target: { value: 'baz' } });
    fireEvent.click(screen.getByText('Replace all'));
    expect(onChange).toHaveBeenLastCalledWith('baz bar baz');

    fireEvent.keyDown(searchField, { key: 'Escape', keyCode: 27 });
    expect(screen.queryByLabelText('Find')).toBeNull();
    unmount();
  });
});
