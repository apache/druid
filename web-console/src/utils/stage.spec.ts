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

import { Stage } from './stage';

describe('Stage', () => {
  it('checks equality properly', () => {
    const stage = new Stage(100, 50);
    expect(stage.equals(new Stage(100, 50))).toBe(true);
    expect(stage.equals(new Stage(100, 60))).toBe(false);
    expect(stage.equals(undefined)).toBe(false);
  });

  it('applies margins without mutating the original stage', () => {
    const stage = new Stage(200, 100);
    const inner = stage.applyMargin({ top: 10, right: 20, bottom: 15, left: 30 });
    expect(inner.toWidthHeight()).toEqual({ width: 150, height: 75 });
    expect(stage.toWidthHeight()).toEqual({ width: 200, height: 100 });
  });

  it('detects invalid dimensions and formats viewBox', () => {
    expect(new Stage(0, 10).isInvalid()).toBe(true);
    expect(new Stage(10, -5).isInvalid()).toBe(true);
    expect(new Stage(10, 20).isInvalid()).toBe(false);
    expect(new Stage(300, 150).toViewBox()).toEqual('0 0 300 150');
  });
});
