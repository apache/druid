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

package org.apache.druid.collections.spatial;

import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Utilities for generating spatial test data.
 */
public class SpatialUtils
{
  private static Random random = ThreadLocalRandom.current();

  /**
   * Meters per degree of latitude on the sphere used by {@link RTreeUtils#calculateHaversineDistance}.
   */
  private static final double METERS_PER_DEGREE = 6371000.0 * Math.PI / 180;

  /**
   * Fraction of the radius by which generated points stay clear of the circle's edge. It must exceed the error from
   * our flat-earth offsets and from rounding coordinates to float, which is up to about a third of a meter.
   */
  private static final double EDGE_MARGIN = 0.01;

  /**
   * Returns random points whose haversine distance from the center, in meters, is either less than
   * {@code circleRadius} or greater than it, with a margin of {@link #EDGE_MARGIN} times the radius.
   */
  public static float[][] generateGeoCoordinatesAroundCircle(
      float circleCenterLat,
      float circleCenterLon,
      float circleRadius,
      int numberOfPoints,
      boolean shouldBeInside
  )
  {
    float[][] geoCoordinates = new float[numberOfPoints][2];

    for (int i = 0; i < numberOfPoints; i++) {
      double angle = 2 * Math.PI * random.nextDouble();
      double distance;
      if (shouldBeInside) {
        // Generate random distance within the circle's radius
        distance = (1 - EDGE_MARGIN) * circleRadius * Math.sqrt(random.nextDouble());
      } else {
        // Generate random points outside of circle but slightly beyond the circle's radius
        distance = (1 + EDGE_MARGIN) * circleRadius + 100 * random.nextDouble();
      }

      // Calculate new latitude and longitude
      double latitude = circleCenterLat + distance * Math.cos(angle) / METERS_PER_DEGREE;
      double longitude = circleCenterLon
                         + distance * Math.sin(angle) / (METERS_PER_DEGREE * Math.cos(Math.toRadians(latitude)));

      geoCoordinates[i][0] = (float) latitude;
      geoCoordinates[i][1] = (float) longitude;
    }
    return geoCoordinates;
  }
}
