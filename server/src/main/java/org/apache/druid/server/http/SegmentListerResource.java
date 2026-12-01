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

package org.apache.druid.server.http;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.jaxrs.smile.SmileMediaTypes;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import com.sun.jersey.spi.container.ResourceFilters;
import org.apache.druid.client.HttpServerInventoryView;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.guice.annotations.Smile;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.query.SegmentDescriptor;
import org.apache.druid.segment.loading.SegmentLoaderConfig;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.coordination.BatchDataSegmentAnnouncer;
import org.apache.druid.server.coordination.ChangeRequestHistory;
import org.apache.druid.server.coordination.ChangeRequestsSnapshot;
import org.apache.druid.server.coordination.DataSegmentChangeRequest;
import org.apache.druid.server.coordination.DataSegmentChangeResponse;
import org.apache.druid.server.coordination.SegmentLoadDropHandler;
import org.apache.druid.server.coordinator.loading.HttpLoadQueuePeon;
import org.apache.druid.server.http.AsyncRequest.AsyncResponse;
import org.apache.druid.server.http.security.StateResourceFilter;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentBloomFilter;
import org.apache.druid.timeline.SegmentId;

import javax.annotation.Nullable;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.Consumes;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;

/**
 * Endpoints exposed here are to be used only for druid internal management of segments by Coordinators, Brokers etc.
 */
@Path("/druid-internal/v1/segments")
@ResourceFilters(StateResourceFilter.class)
public class SegmentListerResource
{
  public static final String BLOOM_FILTERS_PATH = "/bloomFilters";
  public static final int MAX_BLOOM_REQUEST_SEGMENTS = 16;

  // Limit transient decoded summaries across all Brokers, including while a response is being written.
  private static final Semaphore BLOOM_READ_SLOTS = new Semaphore(2);

  protected static final EmittingLogger log = new EmittingLogger(SegmentListerResource.class);

  protected final ObjectMapper jsonMapper;
  protected final ObjectMapper smileMapper;
  private final BatchDataSegmentAnnouncer announcer;
  private final SegmentLoadDropHandler loadDropRequestHandler;
  @Nullable
  private final SegmentManager segmentManager;

  @Inject
  public SegmentListerResource(
      @Json ObjectMapper jsonMapper,
      @Smile ObjectMapper smileMapper,
      @Nullable BatchDataSegmentAnnouncer announcer,
      @Nullable SegmentLoadDropHandler loadDropRequestHandler,
      @Nullable SegmentManager segmentManager
  )
  {
    this.jsonMapper = jsonMapper;
    this.smileMapper = smileMapper;
    this.announcer = announcer;
    this.loadDropRequestHandler = loadDropRequestHandler;
    this.segmentManager = segmentManager;
  }

  /**
   * This endpoint is used by HttpServerInventoryView to keep an up-to-date list of segments served by
   * historical/realtime nodes.
   *
   * This endpoint lists segments served by this server and can also incrementally provide the segments added/dropped
   * since last response.
   *
   * Here is how, this is used.
   *
   * (1) Client sends first request /druid/internal/v1/segments?counter=-1&timeout=<timeout>
   * Server responds with list of segments currently served and a {@code <counter,hash>} pair.
   *
   * (2) Client sends subsequent requests /druid/internal/v1/segments?counter=<counter>&hash=<hash>&timeout=<timeout>
   * Where {@code <counter,hash>} values are used from the last response. Server responds with list of segment updates
   * since given counter.
   *
   * This endpoint makes the client wait till either there is some segment update or given timeout elapses.
   *
   * So, clients keep on sending next request immediately after receiving the response in order to keep the list
   * of segments served by this server up-to-date.
   *
   * @param counter counter received in last response.
   * @param hash hash received in last response.
   * @param timeout after which response is sent even if there are no new segment updates.
   * @param req
   * @return null to avoid "MUST return a non-void type" warning.
   */
  @GET
  @Produces({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  @Consumes({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  public Void getSegments(
      @QueryParam("counter") long counter,
      @QueryParam("hash") long hash,
      @QueryParam("timeout") long timeout,
      @Context final HttpServletRequest req
  )
  {
    if (announcer == null) {
      sendErrorResponse(req, HttpServletResponse.SC_NOT_FOUND, "announcer is not available.");
      return null;
    }

    if (timeout <= 0) {
      sendErrorResponse(req, HttpServletResponse.SC_BAD_REQUEST, "timeout must be positive.");
      return null;
    }

    final ResponseContext context = createContext(req.getHeader("Accept"));
    final ListenableFuture<ChangeRequestsSnapshot<DataSegmentChangeRequest>> future = announcer.getSegmentChangesSince(
        new ChangeRequestHistory.Counter(
            counter,
            hash
        )
    );

    AsyncRequest.create(req, future, timeout)
                .contentType(context.inputMapper, context.contentType)
                .onTimeout(HttpServletResponse.SC_NO_CONTENT)
                .onSuccess(
                    result -> AsyncResponse.of(
                        HttpServletResponse.SC_OK,
                        result,
                        HttpServerInventoryView.SEGMENT_LIST_RESP_TYPE_REF
                    )
                )
                .onFailure(th -> th instanceof IllegalArgumentException
                                  ? AsyncResponse.error(HttpServletResponse.SC_BAD_REQUEST, th.getMessage())
                                  : AsyncResponse.error(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, th.getMessage()))
                .start();
    return null;
  }

  /**
   * Reads verified summaries for the selected replica. The request size bounds the additional response payload and
   * the number of local index reads. A loaded segment can disappear while the request is in flight.
   */
  @POST
  @Path(BLOOM_FILTERS_PATH)
  @Produces({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  @Consumes({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  public Response getBloomFilters(
      @Nullable List<BloomFilterRequest> requests,
      @Context HttpServletRequest req
  )
  {
    if (announcer == null || segmentManager == null) {
      return Response.status(Response.Status.NOT_FOUND).build();
    }
    if (requests == null || requests.size() > MAX_BLOOM_REQUEST_SEGMENTS) {
      return Response.status(Response.Status.BAD_REQUEST).build();
    }

    final ResponseContext context = createContext(req.getHeader("Accept"));
    final StreamingOutput output = response -> {
      if (!BLOOM_READ_SLOTS.tryAcquire()) {
        throw new WebApplicationException(Response.Status.SERVICE_UNAVAILABLE);
      }
      try {
        context.inputMapper.writeValue(response, readBloomFilters(requests));
      }
      finally {
        BLOOM_READ_SLOTS.release();
      }
    };
    return Response.ok(output, context.contentType).build();
  }

  private Map<String, SegmentBloomFilter.Summaries> readBloomFilters(List<BloomFilterRequest> requests)
  {
    final Map<String, SegmentBloomFilter.Summaries> summaries = new HashMap<>();
    for (BloomFilterRequest request : requests) {
      if (request == null || request.dataSource() == null || request.descriptor() == null
          || request.fingerprint() == null || summaries.containsKey(request.fingerprint())) {
        continue;
      }

      final SegmentDescriptor descriptor = request.descriptor();
      if (descriptor.getInterval() == null || descriptor.getVersion() == null) {
        continue;
      }
      final SegmentId id = SegmentId.of(
          request.dataSource(),
          descriptor.getInterval(),
          descriptor.getVersion(),
          descriptor.getPartitionNumber()
      );
      final DataSegment announced = announcer.getAnnouncedSegment(id);
      if (announced != null && request.fingerprint().equals(announced.getBloomFilterFingerprint())) {
        final Map<String, SegmentBloomFilter> filters =
            segmentManager.readVerifiedBloomFilters(id, request.fingerprint());
        if (filters != null) {
          summaries.put(request.fingerprint(), new SegmentBloomFilter.Summaries(filters));
        }
      }
    }
    return summaries;
  }

  public record BloomFilterRequest(
      @JsonProperty("dataSource") String dataSource,
      @JsonProperty("descriptor") SegmentDescriptor descriptor,
      @JsonProperty("fingerprint") String fingerprint
  )
  {
  }

  /**
   * This endpoint is used by HttpLoadQueuePeon to assign segment load/drop requests batch. This endpoint makes the
   * client wait till one of the following events occur. Note that this is implemented using async IO so no jetty
   * threads are held while in wait.
   * <ol>
   *   <li>Given timeout elapses.</li>
   *   <li>Some load/drop request completed.</li>
   * </ol>
   * It returns a map of "load/drop request -> SUCCESS/FAILED/PENDING status" for each request in the batch.
   */
  @POST
  @Path("/changeRequests")
  @Produces({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  @Consumes({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  public void applyDataSegmentChangeRequests(
      @QueryParam("timeout") long timeout,
      @QueryParam("loadingMode") @Nullable SegmentLoadingMode loadingMode,
      List<DataSegmentChangeRequest> changeRequestList,
      @Context final HttpServletRequest req
  )
  {
    if (loadDropRequestHandler == null) {
      sendErrorResponse(req, HttpServletResponse.SC_NOT_FOUND, "load/drop handler is not available.");
      return;
    }

    if (timeout <= 0) {
      sendErrorResponse(req, HttpServletResponse.SC_BAD_REQUEST, "timeout must be positive.");
      return;
    }

    if (changeRequestList == null || changeRequestList.isEmpty()) {
      sendErrorResponse(req, HttpServletResponse.SC_BAD_REQUEST, "No change requests provided.");
      return;
    }

    final ResponseContext context = createContext(req.getHeader("Accept"));
    final ListenableFuture<List<DataSegmentChangeResponse>> future =
        loadDropRequestHandler.processBatch(changeRequestList, loadingMode == null ? SegmentLoadingMode.NORMAL : loadingMode);

    AsyncRequest.create(req, future, timeout)
                .contentType(context.inputMapper, context.contentType)
                .onTimeout(HttpServletResponse.SC_NO_CONTENT)
                .onSuccess(
                    result -> AsyncResponse.of(
                        HttpServletResponse.SC_OK,
                        result,
                        HttpLoadQueuePeon.RESPONSE_ENTITY_TYPE_REF
                    )
                )
                .onFailure(th -> th instanceof IllegalArgumentException
                                  ? AsyncResponse.error(HttpServletResponse.SC_BAD_REQUEST, th.getMessage())
                                  : AsyncResponse.error(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, th.getMessage()))
                .start();
  }

  @GET
  @Path("/loadCapabilities")
  @Produces({MediaType.APPLICATION_JSON, SmileMediaTypes.APPLICATION_JACKSON_SMILE})
  public Response getSegmentLoadingCapabilities(
      @Context final HttpServletRequest req
  )
  {
    if (loadDropRequestHandler == null) {
      return Response.status(Response.Status.INTERNAL_SERVER_ERROR).build();
    }

    SegmentLoaderConfig config = loadDropRequestHandler.getSegmentLoaderConfig();
    SegmentLoadingCapabilities capabilitiesResponse =
        new SegmentLoadingCapabilities(config.getNumLoadingThreads(), config.getNumBootstrapThreads());

    return Response.status(Response.Status.OK).entity(capabilitiesResponse).build();
  }

  private void sendErrorResponse(HttpServletRequest req, int code, String error)
  {
    AsyncRequest.completed(req, jsonMapper, AsyncResponse.error(code, error));
  }

  private ResponseContext createContext(String requestType)
  {
    boolean isSmile = SmileMediaTypes.APPLICATION_JACKSON_SMILE.equals(requestType);
    return isSmile
           ? new ResponseContext(smileMapper, SmileMediaTypes.APPLICATION_JACKSON_SMILE)
           : new ResponseContext(jsonMapper, MediaType.APPLICATION_JSON);
  }

  private static class ResponseContext
  {
    private final ObjectMapper inputMapper;
    private final String contentType;

    ResponseContext(ObjectMapper inputMapper, String contentType)
    {
      this.inputMapper = inputMapper;
      this.contentType = contentType;
    }
  }
}
