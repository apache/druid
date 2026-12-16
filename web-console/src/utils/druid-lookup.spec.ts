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

import { isLookupsUninitialized } from './druid-lookup';

describe('druid-lookup', () => {
  describe('isLookupsUninitialized', () => {
    it('returns true when error response status is 404', () => {
      const error = Object.assign(new Error('Not found'), { response: { status: 404 } });
      expect(isLookupsUninitialized(error)).toBe(true);
    });

    it('returns false for other statuses or missing error', () => {
      const error500 = Object.assign(new Error('Server error'), { response: { status: 500 } });
      expect(isLookupsUninitialized(error500)).toBe(false);
      expect(isLookupsUninitialized(new Error('Plain error'))).toBe(false);
      expect(isLookupsUninitialized(undefined)).toBe(false);
    });
  });
});
