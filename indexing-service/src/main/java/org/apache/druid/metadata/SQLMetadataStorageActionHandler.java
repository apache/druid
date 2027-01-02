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

package org.apache.druid.metadata;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Optional;
import com.google.common.base.Throwables;
import com.google.common.collect.Maps;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.indexer.TaskIdStatus;
import org.apache.druid.indexer.TaskIdentifier;
import org.apache.druid.indexer.TaskInfo;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.TaskLock;
import org.apache.druid.indexing.common.task.Task;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.metadata.TaskLookup.CompleteTaskLookup;
import org.apache.druid.metadata.TaskLookup.TaskLookupType;
import org.joda.time.DateTime;
import org.skife.jdbi.v2.Batch;
import org.skife.jdbi.v2.Handle;
import org.skife.jdbi.v2.Query;
import org.skife.jdbi.v2.StatementContext;
import org.skife.jdbi.v2.exceptions.CallbackFailedException;
import org.skife.jdbi.v2.tweak.HandleCallback;
import org.skife.jdbi.v2.tweak.ResultSetMapper;
import org.skife.jdbi.v2.util.ByteArrayMapper;

import javax.annotation.Nullable;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public abstract class SQLMetadataStorageActionHandler
    implements MetadataStorageActionHandler
{
  private static final EmittingLogger log = new EmittingLogger(SQLMetadataStorageActionHandler.class);
  private static final String CONTEXT_KEY_IS_TRANSIENT = "isTransient";
  private static final String COLUMNS_WITH_PAYLOAD = "id, status_payload, created_date, datasource, payload";
  private static final String COLUMNS_WITHOUT_PAYLOAD = "id, status_payload, created_date, datasource, group_id, type";

  private final SQLMetadataConnector connector;
  private final ObjectMapper jsonMapper;

  private final String entryTable;
  private final String lockTable;

  private final TaskInfoMapper taskInfoMapper;
  private final TaskStatusMapper taskStatusMapper;
  private final TaskStatusMapperFromPayload taskStatusMapperFromPayload;
  private final TaskIdentifierMapper taskIdentifierMapper;

  private Future<Boolean> taskMigrationCompleteFuture;

  @SuppressWarnings("PMD.UnnecessaryFullyQualifiedName")
  public SQLMetadataStorageActionHandler(
      final SQLMetadataConnector connector,
      final ObjectMapper jsonMapper,
      final String entryTable,
      final String lockTable
  )
  {
    this.connector = connector;
    this.jsonMapper = jsonMapper.copy().addMixIn(PasswordProvider.class, PasswordProviderRedactionMixIn.class);
    this.entryTable = entryTable;
    this.lockTable = lockTable;
    this.taskInfoMapper = new TaskInfoMapper(jsonMapper);
    this.taskStatusMapper = new TaskStatusMapper(jsonMapper);
    this.taskStatusMapperFromPayload = new TaskStatusMapperFromPayload(jsonMapper);
    this.taskIdentifierMapper = new TaskIdentifierMapper(jsonMapper);
  }

  protected SQLMetadataConnector getConnector()
  {
    return connector;
  }

  protected ObjectMapper getJsonMapper()
  {
    return jsonMapper;
  }

  protected String getEntryTable()
  {
    return entryTable;
  }

  @Override
  public void insert(
      final String id,
      final DateTime timestamp,
      final String dataSource,
      final @NotNull Task entry,
      final boolean active,
      final TaskStatus status,
      final String type,
      final String groupId
  )
  {
    try {
      getConnector().retryWithHandle(
          handle -> insertEntryWithHandle(handle, id, timestamp, dataSource, entry, active, status, type, groupId),
          this::isTransientDruidException
      );
    }
    catch (CallbackFailedException e) {
      propagateAsRuntimeException(e.getCause());
    }
    catch (Exception e) {
      propagateAsRuntimeException(e);
    }
  }

  private void propagateAsRuntimeException(Throwable t)
  {
    if (t != null) {
      Throwables.throwIfUnchecked(t);
    }
    throw new RuntimeException(t);
  }

  /**
   * Inserts the given entry into the metadata store. This method wraps any
   * exception thrown in a {@link DruidException}. When used in a HandleCallback,
   * that exception is further wrapped in a {@link CallbackFailedException}.
   */
  private Void insertEntryWithHandle(
      Handle handle,
      String entryId,
      DateTime timestamp,
      String dataSource,
      Object entry,
      boolean active,
      Object status,
      String type,
      String groupId
  )
  {
    try {
      final String sql = StringUtils.format(
          "INSERT INTO %s (id, created_date, datasource, payload, type, group_id, active, status_payload) "
          + "VALUES (:id, :created_date, :datasource, :payload, :type, :group_id, :active, :status_payload)",
          getEntryTable()
      );
      handle.createStatement(sql)
            .bind("id", entryId)
            .bind("created_date", timestamp.toString())
            .bind("datasource", dataSource)
            .bind("payload", jsonMapper.writeValueAsBytes(entry))
            .bind("type", type)
            .bind("group_id", groupId)
            .bind("active", active)
            .bind("status_payload", jsonMapper.writeValueAsBytes(status))
            .execute();
      return null;
    }
    catch (Throwable t) {
      throw wrapInDruidException(entryId, t);
    }
  }

  private boolean isTransientDruidException(Throwable t)
  {
    if (t instanceof CallbackFailedException) {
      return isTransientDruidException(t.getCause());
    } else if (t instanceof DruidException) {
      return Boolean.parseBoolean(((DruidException) t).getContextValue(CONTEXT_KEY_IS_TRANSIENT));
    } else {
      return getConnector().isTransientException(t);
    }
  }

  @Override
  public boolean setStatus(final String entryId, final boolean active, final TaskStatus status)
  {
    return connector.retryWithHandle(
        new HandleCallback<>()
        {
          @Override
          public Boolean withHandle(Handle handle) throws Exception
          {
            return handle.createStatement(
                StringUtils.format(
                    "UPDATE %s SET active = :active, status_payload = :status_payload WHERE id = :id AND active = TRUE",
                    entryTable
                )
            )
                         .bind("id", entryId)
                         .bind("active", active)
                         .bind("status_payload", jsonMapper.writeValueAsBytes(status))
                         .execute() == 1;
          }
        }
    );
  }

  @Override
  public Optional<Task> getEntry(final String entryId)
  {
    return connector.retryWithHandle(
        new HandleCallback<>()
        {
          @Override
          public Optional<Task> withHandle(Handle handle) throws Exception
          {
            byte[] res = handle.createQuery(
                StringUtils.format("SELECT payload FROM %s WHERE id = :id", entryTable)
            )
                               .bind("id", entryId)
                               .map(ByteArrayMapper.FIRST)
                               .first();

            return Optional.fromNullable(
                res == null ? null : jsonMapper.readValue(res, Task.class)
            );
          }
        }
    );

  }

  @Override
  public Optional<TaskStatus> getStatus(final String entryId)
  {
    return connector.retryWithHandle(
        new HandleCallback<>()
        {
          @Override
          public Optional<TaskStatus> withHandle(Handle handle) throws Exception
          {
            byte[] res = handle.createQuery(
                StringUtils.format("SELECT status_payload FROM %s WHERE id = :id", entryTable)
            )
                               .bind("id", entryId)
                               .map(ByteArrayMapper.FIRST)
                               .first();

            return Optional.fromNullable(
                res == null ? null : jsonMapper.readValue(res, TaskStatus.class)
            );
          }
        }
    );
  }

  @Override
  @Nullable
  public TaskInfo getTaskInfo(String entryId)
  {
    return connector.retryWithHandle(handle -> {
      final String query = StringUtils.format(
          "SELECT id, status_payload, payload, datasource, created_date FROM %s WHERE id = :id",
          entryTable
      );
      return handle.createQuery(query)
                   .bind("id", entryId)
                   .map(taskInfoMapper)
                   .first();
    });
  }

  @Override
  public List<TaskInfo> getTaskInfos(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String dataSource
  )
  {
    return getConnector().retryTransaction(
        (handle, status) -> {
          final List<TaskInfo> tasks = new ArrayList<>();
          final SqlPredicateBuilder predicate = new SqlPredicateBuilder(dataSource, TaskStorageQueryFilter.NONE, true);
          for (Entry<TaskLookupType, TaskLookup> entry : taskLookups.entrySet()) {
            final Query<Map<String, Object>> query;
            switch (entry.getKey()) {
              case ACTIVE:
                query = createActiveTaskStreamingQuery(handle, predicate, COLUMNS_WITH_PAYLOAD);
                tasks.addAll(query.map(taskInfoMapper).list());
                break;
              case COMPLETE:
                query = createCompletedTaskStreamingQuery(
                    handle,
                    (CompleteTaskLookup) entry.getValue(),
                    predicate,
                    COLUMNS_WITH_PAYLOAD
                );
                tasks.addAll(query.map(taskInfoMapper).list());
                break;
              default:
                throw new IAE("Unknown TaskLookupType: [%s]", entry.getKey());
            }
          }
          return tasks.stream().filter(Objects::nonNull).collect(Collectors.toList());
        },
        SQLMetadataConnector.QUIET_RETRIES,
        SQLMetadataConnector.DEFAULT_MAX_TRIES
    );
  }

  @Override
  public List<TaskIdStatus> getTaskStatusList(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String dataSource
  )
  {
    return getTaskStatusList(taskLookups, dataSource, shouldFetchPayload());
  }

  @Override
  public List<TaskRecord> getTaskRecords(
      final Map<TaskLookupType, TaskLookup> taskLookups,
      final TaskStorageQueryFilter filter,
      final Set<TaskRecord.Field> fields
  )
  {
    return getTaskRecords(taskLookups, filter, fields, shouldFetchPayload());
  }

  /**
   * Whether task status queries must read the task payload, which is needed until the task migration completes.
   */
  private boolean shouldFetchPayload()
  {
    if (taskMigrationCompleteFuture != null && taskMigrationCompleteFuture.isDone()) {
      try {
        return !taskMigrationCompleteFuture.get();
      }
      catch (Exception e) {
        log.info(e, "Exception getting task migration future");
      }
    }
    return true;
  }

  @VisibleForTesting
  List<TaskIdStatus> getTaskStatusList(
      Map<TaskLookupType, TaskLookup> taskLookups,
      @Nullable String dataSource,
      boolean fetchPayload
  )
  {
    final ResultSetMapper<TaskIdStatus> resultSetMapper =
        fetchPayload ? taskStatusMapperFromPayload : taskStatusMapper;
    final String columns = fetchPayload ? COLUMNS_WITH_PAYLOAD : COLUMNS_WITHOUT_PAYLOAD;
    return getConnector().retryTransaction(
        (handle, status) -> {
          final List<TaskIdStatus> taskMetadataInfos = new ArrayList<>();
          final SqlPredicateBuilder predicate = new SqlPredicateBuilder(dataSource, TaskStorageQueryFilter.NONE, fetchPayload);
          for (Entry<TaskLookupType, TaskLookup> entry : taskLookups.entrySet()) {
            final Query<Map<String, Object>> query = switch (entry.getKey()) {
              case ACTIVE -> createActiveTaskStreamingQuery(handle, predicate, columns);
              case COMPLETE -> createCompletedTaskStreamingQuery(
                  handle,
                  (CompleteTaskLookup) entry.getValue(),
                  predicate,
                  columns
              );
              default -> throw new IAE("Unknown TaskLookupType: [%s]", entry.getKey());
            };
            taskMetadataInfos.addAll(query.map(resultSetMapper).list());
          }
          return taskMetadataInfos;
        },
        SQLMetadataConnector.QUIET_RETRIES,
        SQLMetadataConnector.DEFAULT_MAX_TRIES
    );
  }

  /**
   * @param mayHaveUnmigratedRows whether some rows may have NULL type and group ID, which are then in the task payload
   */
  @VisibleForTesting
  List<TaskRecord> getTaskRecords(
      final Map<TaskLookupType, TaskLookup> taskLookups,
      final TaskStorageQueryFilter filter,
      final Set<TaskRecord.Field> fields,
      final boolean mayHaveUnmigratedRows
  )
  {
    if (filter.matchesNothing()) {
      return List.of();
    }
    // The payload holds the whole task spec, so read it only for the fields that need it.
    final boolean fetchPayload = mayHaveUnmigratedRows
                                 && (fields.contains(TaskRecord.Field.TYPE)
                                     || fields.contains(TaskRecord.Field.GROUP_ID));
    final String columns = getTaskRecordColumns(fields, fetchPayload);
    final SqlPredicateBuilder predicate = new SqlPredicateBuilder(null, filter, mayHaveUnmigratedRows);
    return getConnector().retryTransaction(
        (handle, status) -> {
          final List<TaskRecord> tasks = new ArrayList<>();
          for (final Entry<TaskLookupType, TaskLookup> entry : taskLookups.entrySet()) {
            final boolean active = entry.getKey() == TaskLookupType.ACTIVE;
            if (active ? !filter.includesActiveTasks() : !filter.includesCompleteTasks()) {
              continue;
            }
            final Query<Map<String, Object>> query =
                active
                ? createActiveTaskStreamingQuery(handle, predicate, columns)
                : createCompletedTaskStreamingQuery(handle, (CompleteTaskLookup) entry.getValue(), predicate, columns);
            final ResultSetMapper<TaskRecord> mapper = (index, resultSet, context) -> toTaskRecord(resultSet, fields, active, fetchPayload);
            tasks.addAll(query.map(mapper).list());
          }
          return tasks;
        },
        SQLMetadataConnector.QUIET_RETRIES,
        SQLMetadataConnector.DEFAULT_MAX_TRIES
    );
  }

  /**
   * Returns the columns of the task table that hold the given fields.
   */
  private static String getTaskRecordColumns(final Set<TaskRecord.Field> fields, final boolean fetchPayload)
  {
    final List<String> columns = new ArrayList<>();
    columns.add("id");
    if (fields.contains(TaskRecord.Field.DATASOURCE)) {
      columns.add("datasource");
    }
    if (fields.contains(TaskRecord.Field.CREATED_TIME)) {
      columns.add("created_date");
    }
    if (fields.contains(TaskRecord.Field.STATUS)) {
      columns.add("status_payload");
    }
    if (fetchPayload) {
      columns.add("payload");
    } else {
      if (fields.contains(TaskRecord.Field.TYPE)) {
        columns.add("type");
      }
      if (fields.contains(TaskRecord.Field.GROUP_ID)) {
        columns.add("group_id");
      }
    }
    return String.join(", ", columns);
  }

  /**
   * Reads the current row, which has the columns of {@link #getTaskRecordColumns}.
   */
  private TaskRecord toTaskRecord(
      final ResultSet resultSet,
      final Set<TaskRecord.Field> fields,
      final boolean active,
      final boolean fetchPayload
  ) throws SQLException
  {
    final String id = resultSet.getString("id");
    final String type;
    final String groupId;
    TaskStatus status = null;
    try {
      if (fetchPayload) {
        final ObjectNode payload = jsonMapper.readValue(resultSet.getBytes("payload"), ObjectNode.class);
        type = payload.get("type").asText();
        groupId = payload.get("groupId").asText();
      } else {
        type = fields.contains(TaskRecord.Field.TYPE) ? resultSet.getString("type") : null;
        groupId = fields.contains(TaskRecord.Field.GROUP_ID) ? resultSet.getString("group_id") : null;
      }
      if (fields.contains(TaskRecord.Field.STATUS)) {
        status = jsonMapper.readValue(resultSet.getBytes("status_payload"), TaskStatus.class);
      }
    }
    catch (IOException e) {
      log.error(e, "Could not deserialize the payload or status_payload of task[%s]", id);
      throw new SQLException(e);
    }
    return TaskRecord.fromStorage(
        id,
        groupId,
        type,
        fields.contains(TaskRecord.Field.DATASOURCE) ? resultSet.getString("datasource") : null,
        fields.contains(TaskRecord.Field.CREATED_TIME) ? resultSet.getString("created_date") : null,
        active,
        status == null ? null : status.getStatusCode(),
        status == null ? 0 : status.getDuration(),
        status == null ? null : status.getLocation(),
        status == null ? null : status.getErrorMsg()
    );
  }

  /**
   * Wraps the given error in a user-friendly DruidException.
   */
  private DruidException wrapInDruidException(String taskId, Throwable t)
  {
    if (SQLMetadataConnector.isStatementException(t) && getEntry(taskId).isPresent()) {
      return InvalidInput.exception("Task [%s] already exists", taskId);
    } else if (connector.isRootCausePacketTooBigException(t)) {
      return InvalidInput.exception(
          "Payload for task [%s] exceeds the max allowed packet limit."
          + " If you encountered this error while running native batch ingestion,"
          + " set a 'splitHintSpec' to reduce the payload of each task."
          + " If not running native batch ingestion, report this error to your operator.",
          taskId
      );
    } else {
      return DruidException.forPersona(DruidException.Persona.OPERATOR)
                           .ofCategory(DruidException.Category.RUNTIME_FAILURE)
                           .build(t, "Encountered metadata exception for task [%s]", taskId)
                           .withContext(CONTEXT_KEY_IS_TRANSIENT, connector.isTransientException(t));
    }
  }

  /**
   * Fetches completed tasks.
   * Uses streaming SQL query to avoid fetching too many rows at once into memory
   * @param handle db handle
   * @param lookup range of created times to read, and most tasks to return
   * @param predicate predicate on the task table
   * @param columns columns of the task table to select
   * @return query for completed tasks of interest
   */
  private Query<Map<String, Object>> createCompletedTaskStreamingQuery(
      final Handle handle,
      final CompleteTaskLookup lookup,
      final SqlPredicateBuilder predicate,
      final String columns
  )
  {
    final DateTime end = lookup.getCreatedTimeEnd();
    final Integer maxNumStatuses = lookup.getMaxTaskStatuses();
    String sql = StringUtils.format(
        "SELECT %s FROM %s "
        + "WHERE "
        + "active = FALSE AND created_date >= :start "
        + (end == null ? "" : "AND created_date < :end ")
        + predicate.getSql()
        + "ORDER BY created_date DESC",
        columns,
        getEntryTable()
    );

    if (maxNumStatuses != null) {
      sql = decorateSqlWithLimit(sql);
    }
    Query<Map<String, Object>> query = handle.createQuery(sql)
                                             .bind("start", lookup.getCreatedTimeStart().toString())
                                             .setFetchSize(connector.getStreamingFetchSize());

    if (end != null) {
      query = query.bind("end", end.toString());
    }
    if (maxNumStatuses != null) {
      query = query.bind("n", maxNumStatuses);
    }
    return predicate.bind(query);
  }

  protected abstract String decorateSqlWithLimit(String sql);

  /**
   * Fetches active tasks.
   * Uses streaming SQL query to avoid fetching too many rows at once into memory
   * @param handle db handle
   * @param predicate predicate on the task table
   * @param columns columns of the task table to select
   * @return query for active tasks of interest
   */
  private Query<Map<String, Object>> createActiveTaskStreamingQuery(
      final Handle handle,
      final SqlPredicateBuilder predicate,
      final String columns
  )
  {
    final String sql = StringUtils.format(
        "SELECT %s FROM %s "
        + "WHERE "
        + "active = TRUE " + predicate.getSql()
        + "ORDER BY created_date",
        columns,
        entryTable
    );

    final Query<Map<String, Object>> query = handle.createQuery(sql)
                                                   .setFetchSize(connector.getStreamingFetchSize());
    return predicate.bind(query);
  }

  private class TaskStatusMapperFromPayload implements ResultSetMapper<TaskIdStatus>
  {
    private final ObjectMapper objectMapper;

    TaskStatusMapperFromPayload(ObjectMapper objectMapper)
    {
      this.objectMapper = objectMapper;
    }

    @Override
    public TaskIdStatus map(int index, ResultSet resultSet, StatementContext context)
        throws SQLException
    {
      return toTaskIdentifierInfo(objectMapper, resultSet, true);
    }
  }

  private class TaskStatusMapper implements ResultSetMapper<TaskIdStatus>
  {
    private final ObjectMapper objectMapper;

    TaskStatusMapper(ObjectMapper objectMapper)
    {
      this.objectMapper = objectMapper;
    }

    @Override
    public TaskIdStatus map(int index, ResultSet resultSet, StatementContext context)
        throws SQLException
    {
      return toTaskIdentifierInfo(objectMapper, resultSet, false);
    }
  }

  private TaskIdStatus toTaskIdentifierInfo(ObjectMapper objectMapper,
                                                                ResultSet resultSet,
                                                                boolean usePayload
  ) throws SQLException
  {
    String type;
    String groupId;
    if (usePayload) {
      try {
        ObjectNode payload = objectMapper.readValue(resultSet.getBytes("payload"), ObjectNode.class);
        type = payload.get("type").asText();
        groupId = payload.get("groupId").asText();
      }
      catch (IOException e) {
        log.error(e, "Encountered exception while deserializing task payload");
        throw new SQLException(e);
      }
    } else {
      type = resultSet.getString("type");
      groupId = resultSet.getString("group_id");
    }

    String id = resultSet.getString("id");
    DateTime createdTime = DateTimes.of(resultSet.getString("created_date"));
    TaskStatus status;
    try {
      status = objectMapper.readValue(resultSet.getBytes("status_payload"), TaskStatus.class);
    }
    catch (IOException e) {
      log.error(e, "Encountered exception while deserializing task status_payload");
      throw new SQLException(e);
    }
    String datasource = resultSet.getString("datasource");
    TaskIdentifier taskIdentifier = new TaskIdentifier(id, groupId, type);

    return new TaskIdStatus(taskIdentifier, status, datasource, createdTime);
  }

  static class TaskIdentifierMapper implements ResultSetMapper<TaskIdentifier>
  {
    private final ObjectMapper objectMapper;

    TaskIdentifierMapper(ObjectMapper objectMapper)
    {
      this.objectMapper = objectMapper;
    }

    @Override
    public TaskIdentifier map(int index, ResultSet resultSet, StatementContext context)
        throws SQLException
    {
      try {
        ObjectNode payload = objectMapper.readValue(resultSet.getBytes("payload"), ObjectNode.class);
        // If field is absent (older task version), use blank string to avoid a loop of migration of such tasks.
        JsonNode type = payload.get("type");
        JsonNode groupId = payload.get("groupId");
        return new TaskIdentifier(
            resultSet.getString("id"),
            groupId == null ? "" : groupId.asText(),
            type == null ? "" : type.asText()
        );
      }
      catch (IOException e) {
        log.error(e, "Encountered exception while deserializing task payload");
        throw new SQLException(e);
      }
    }
  }

  private static class TaskInfoMapper implements ResultSetMapper<TaskInfo>
  {
    private final ObjectMapper objectMapper;

    TaskInfoMapper(ObjectMapper objectMapper)
    {
      this.objectMapper = objectMapper;
    }

    @Nullable
    @Override
    public TaskInfo map(int index, ResultSet resultSet, StatementContext context)
        throws SQLException
    {
      Task task;
      try {
        task = objectMapper.readValue(resultSet.getBytes("payload"), Task.class);
      }
      catch (IOException e) {
        log.warn("Encountered exception[%s] while deserializing task payload, setting payload to null", e.getMessage());
        return null;
      }
      try {
        TaskStatus status = objectMapper.readValue(resultSet.getBytes("status_payload"), TaskStatus.class);
        return new TaskInfo(
            DateTimes.of(resultSet.getString("created_date")),
            status,
            task
        );
      }
      catch (IOException e) {
        log.error(e, "Encountered exception while deserializing task status_payload");
        throw new SQLException(e);
      }
    }
  }

  @Override
  public boolean addLock(final String entryId, final TaskLock lock)
  {
    return connector.retryWithHandle(
        handle -> addLock(handle, entryId, lock)
    );
  }

  private boolean addLock(Handle handle, String entryId, Object lock) throws JsonProcessingException
  {
    final String statement = StringUtils.format(
        "INSERT INTO %1$s (task_id, lock_payload) VALUES (:entryId, :payload)",
        lockTable
    );
    return handle.createStatement(statement)
                 .bind("entryId", entryId)
                 .bind("payload", jsonMapper.writeValueAsBytes(lock))
                 .execute() == 1;
  }

  @Override
  public boolean replaceLock(final String entryId, final long oldLockId, final TaskLock newLock)
  {
    return connector.retryTransaction(
        (handle, transactionStatus) -> {
          int numDeletedRows = removeLock(handle, oldLockId);

          if (numDeletedRows != 1) {
            transactionStatus.setRollbackOnly();
            final String message = numDeletedRows == 0 ?
                                   StringUtils.format("Cannot find lock[%d]", oldLockId) :
                                   StringUtils.format("Found multiple locks for lockId[%d]", oldLockId);
            throw new RuntimeException(message);
          }

          return addLock(handle, entryId, newLock);
        },
        SQLMetadataConnector.QUIET_RETRIES,
        SQLMetadataConnector.DEFAULT_MAX_TRIES
    );
  }

  @Override
  public void removeLock(final long lockId)
  {
    connector.retryWithHandle(
        handle -> removeLock(handle, lockId)
    );
  }

  @Override
  public void removeTasksOlderThan(final long timestamp)
  {
    DateTime dateTime = DateTimes.utc(timestamp);
    connector.retryWithHandle(
        handle ->
          handle.createStatement(
              StringUtils.format(
                  "DELETE FROM %s WHERE created_date < :date_time AND active = false",
                  entryTable
              )
          ).bind("date_time", dateTime.toString()).execute()
    );
  }

  private int removeLock(Handle handle, long lockId)
  {
    return handle.createStatement(StringUtils.format("DELETE FROM %s WHERE id = :id", lockTable))
                 .bind("id", lockId)
                 .execute();
  }

  @Override
  public Map<Long, TaskLock> getLocks(final String entryId)
  {
    return connector.retryWithHandle(
        new HandleCallback<>()
        {
          @Override
          public Map<Long, TaskLock> withHandle(Handle handle)
          {
            return handle.createQuery(
                StringUtils.format(
                    "SELECT id, lock_payload FROM %1$s WHERE task_id = :entryId",
                    lockTable
                )
            )
                         .bind("entryId", entryId)
                         .map(
                             new ResultSetMapper<Pair<Long, TaskLock>>()
                             {
                               @Override
                               public Pair<Long, TaskLock> map(int index, ResultSet r, StatementContext ctx)
                                   throws SQLException
                               {
                                 try {
                                   return Pair.of(
                                       r.getLong("id"),
                                       jsonMapper.readValue(
                                           r.getBytes("lock_payload"),
                                           TaskLock.class
                                       )
                                   );
                                 }
                                 catch (IOException e) {
                                   log.makeAlert(e, "Failed to deserialize lock")
                                      .addData("id", r.getLong("id"))
                                      .addData(
                                          "lockPayload", StringUtils.fromUtf8(r.getBytes("lock_payload"))
                                      )
                                      .emit();
                                   throw new SQLException(e);
                                 }
                               }
                             }
                         )
                         .fold(
                             Maps.newLinkedHashMap(),
                             (accumulator, lock, control, ctx) -> {
                               accumulator.put(lock.lhs, lock.rhs);
                               return accumulator;
                             }
                         );
          }
        }
    );
  }

  @Override
  @Nullable
  public Long getLockId(String entryId, TaskLock lock)
  {
    return getLocks(entryId).entrySet().stream()
                            .filter(entry -> entry.getValue().equals(lock))
                            .map(Entry::getKey)
                            .findAny()
                            .orElse(null);
  }

  private List<TaskIdentifier> fetchTasksWithTypeColumnNullAndIdGreaterThan(String id, int limit)
  {
    List<TaskIdentifier> taskIdentifiers = new ArrayList<>();
    connector.retryWithHandle(
        handle -> {
          String sql = StringUtils.format(
              "SELECT * FROM %1$s WHERE id > '%2$s' AND type IS null ORDER BY id %3$s",
              entryTable, id, connector.limitClause(limit)
          );
          Query<Map<String, Object>> query = handle.createQuery(sql);
          taskIdentifiers.addAll(query.map(taskIdentifierMapper).list());
          return null;
        }
    );
    return taskIdentifiers;
  }

  private int updateColumnsTypeAndGroupIdForTasks(List<TaskIdentifier> taskIdentifiers)
  {
    return connector.retryWithHandle(
        handle -> {
          final Batch batch = handle.createBatch();
          for (TaskIdentifier task : taskIdentifiers) {
            batch.add(
                StringUtils.format(
                    "UPDATE %1$s SET type = '%2$s', group_id = '%3$s' WHERE id = '%4$s'",
                    entryTable, task.getType(), task.getGroupId(), task.getId()
                )
            );
          }
          int[] result = batch.execute();
          return IntStream.of(result).sum();
        }
    );
  }

  @Override
  public void populateTaskTypeAndGroupIdAsync()
  {
    ExecutorService executorService = Executors.newSingleThreadExecutor();
    taskMigrationCompleteFuture = executorService.submit(this::populateTaskTypeAndGroupId);
  }

  /**
   * Utility to migrate existing tasks to the new schema by populating type and groupId synchronously
   *
   * @return true if successful
   */
  @VisibleForTesting
  boolean populateTaskTypeAndGroupId()
  {
    log.debug("Populating columns [task] and [group_id] in task table[%s] from payload.", entryTable);
    String lastUpdatedTaskId = "";
    final int limit = 100;
    int numUpdatedTasks = 0;
    while (true) {
      List<TaskIdentifier> taskIdentifiers;
      try {
        taskIdentifiers = fetchTasksWithTypeColumnNullAndIdGreaterThan(lastUpdatedTaskId, limit);
      }
      catch (Exception e) {
        log.warn(e, "Task migration failed while reading entries from task table");
        return false;
      }
      if (taskIdentifiers.isEmpty()) {
        break;
      }
      try {
        final int updatedCount = updateColumnsTypeAndGroupIdForTasks(taskIdentifiers);
        if (updatedCount > 0) {
          numUpdatedTasks += updatedCount;
          log.info("Successfully updated columns [type] and [group_id] for [%d] tasks.", numUpdatedTasks);
        }
      }
      catch (Exception e) {
        log.warn(e, "Task migration failed while updating entries in task table");
        return false;
      }
      lastUpdatedTaskId = taskIdentifiers.get(taskIdentifiers.size() - 1).getId();

      try {
        Thread.sleep(1000);
      }
      catch (InterruptedException e) {
        log.info("Interrupted, exiting!");
        Thread.currentThread().interrupt();
      }
    }
    if (numUpdatedTasks > 0) {
      log.info("Task migration for table[%s] successful.", entryTable);
    }
    return true;
  }
}
