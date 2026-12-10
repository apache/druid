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

package org.apache.druid.segment;

import com.google.common.base.Preconditions;
import com.google.common.collect.Iterators;
import com.google.common.collect.PeekingIterator;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.segment.column.ColumnDescriptor;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.ColumnTypeFactory;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.data.FrontCodedIntArrayIndexedWriter;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.nested.DictionaryIdLookup;
import org.apache.druid.segment.nested.FieldTypeInfo;
import org.apache.druid.segment.nested.NestedCommonFormatColumn;
import org.apache.druid.segment.nested.NestedCommonFormatColumnFormatSpec;
import org.apache.druid.segment.nested.NestedCommonFormatColumnSerializer;
import org.apache.druid.segment.nested.NestedDataColumnSerializer;
import org.apache.druid.segment.nested.NestedPathFinder;
import org.apache.druid.segment.nested.ScalarDoubleColumnSerializer;
import org.apache.druid.segment.nested.ScalarLongColumnSerializer;
import org.apache.druid.segment.nested.ScalarStringColumnSerializer;
import org.apache.druid.segment.nested.SortedValueDictionary;
import org.apache.druid.segment.nested.VariantColumnSerializer;
import org.apache.druid.segment.serde.NestedCommonFormatColumnPartSerde;
import org.apache.druid.segment.writeout.SegmentWriteOutMedium;
import org.apache.druid.timeline.SegmentBloomFilter;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.nio.ByteOrder;
import java.nio.IntBuffer;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Column merger for {@link AutoTypeColumnIndexer} to eventually produce some form of
 * {@link NestedCommonFormatColumn}.
 * <p>
 * Depending on the types of values encountered
 */
public class AutoTypeColumnMerger implements DimensionMergerV9
{
  private static final Logger log = new Logger(AutoTypeColumnMerger.class);
  public static final Comparator<PeekingIterator<String>> STRING_MERGING_COMPARATOR =
      SimpleDictionaryMergingIterator.makePeekingComparator();
  public static final Comparator<PeekingIterator<Long>> LONG_MERGING_COMPARATOR =
      SimpleDictionaryMergingIterator.makePeekingComparator();
  public static final Comparator<PeekingIterator<Double>> DOUBLE_MERGING_COMPARATOR =
      SimpleDictionaryMergingIterator.makePeekingComparator();

  private final String name;
  private final String outputName;
  private final SegmentWriteOutMedium segmentWriteOutMedium;
  private final Closer closer;
  private NestedCommonFormatColumnSerializer serializer;
  private int segmentBloomFilterBytes;
  @Nullable
  private SegmentBloomFilter segmentBloomFilter;

  private ColumnType logicalType;
  @Nullable
  private final ColumnType castToType;
  private boolean isVariantType = false;
  private byte variantTypeByte = 0x00;
  private final NestedCommonFormatColumnFormatSpec columnFormatSpec;

  private final File segmentBaseDir;

  /**
   * @param name                  column name
   * @param outputName            output smoosh file name. if this is a base table column, it will be the equivalent to
   *                              name, however if this merger is for a projection, this will be prefixed with the
   *                              projection name so that multiple projections can store the same column name at
   *                              different smoosh file "paths"
   * @param castToType            optional mechanism to enforce that all values are a specific type
   * @param columnFormatSpec      column level storage options such as compression format and bitmap type
   * @param segmentWriteOutMedium temporary storage location to stage segment outputs before finalizing into the segment
   * @param closer                resource closer if this merger needs to attach any closables that should be cleaned up
   *                              when the segment is finished writing
   */
  public AutoTypeColumnMerger(
      String name,
      String outputName,
      @Nullable ColumnType castToType,
      NestedCommonFormatColumnFormatSpec columnFormatSpec,
      SegmentWriteOutMedium segmentWriteOutMedium,
      File segmentBaseDir,
      Closer closer
  )
  {

    this.name = name;
    this.outputName = outputName;
    this.castToType = castToType;
    this.columnFormatSpec = columnFormatSpec;
    this.segmentWriteOutMedium = segmentWriteOutMedium;
    this.segmentBaseDir = segmentBaseDir;
    this.closer = closer;
  }

  @Override
  public void enableSegmentBloomFilter(int maxBytes)
  {
    segmentBloomFilterBytes = maxBytes;
  }

  @Nullable
  @Override
  public SegmentBloomFilter getSegmentBloomFilter()
  {
    return segmentBloomFilter;
  }

  @Override
  public void writeMergedValueDictionary(List<IndexableAdapter> adapters) throws IOException
  {
    try {
      long dimStartTime = System.currentTimeMillis();

      int numMergeIndex = 0;
      SortedValueDictionary sortedLookup = null;
      final Indexed[] sortedLookups = new Indexed[adapters.size()];
      final Indexed[] sortedLongLookups = new Indexed[adapters.size()];
      final Indexed[] sortedDoubleLookups = new Indexed[adapters.size()];
      final Indexed<Object[]>[] sortedArrayLookups = new Indexed[adapters.size()];

      final SortedMap<String, FieldTypeInfo.MutableTypeSet> mergedFields = new TreeMap<>();

      boolean forceNested = false;
      Object constantValue = null;
      boolean hasArrays = false;
      boolean isConstant = true;

      for (int i = 0; i < adapters.size(); i++) {
        final IndexableAdapter adapter = adapters.get(i);
        final IndexableAdapter.NestedColumnMergable mergable = closer.register(
            adapter.getNestedColumnMergeables(name)
        );
        if (mergable == null) {
          continue;
        }
        forceNested = forceNested || mergable.isForceNestedType();
        isConstant = isConstant && mergable.isConstant();
        constantValue = mergable.getConstantValue();

        final SortedValueDictionary dimValues = mergable.getValueDictionary();

        boolean allNulls = dimValues == null || dimValues.allNull();
        if (!allNulls) {
          sortedLookup = dimValues;
          mergable.mergeFieldsInto(mergedFields);
          sortedLookups[i] = dimValues.getSortedStrings();
          sortedLongLookups[i] = dimValues.getSortedLongs();
          sortedDoubleLookups[i] = dimValues.getSortedDoubles();
          sortedArrayLookups[i] = dimValues.getSortedArrays();
          hasArrays = sortedArrayLookups[i].size() > 0;
          numMergeIndex++;
        }
      }

      // check to see if we can specialize the serializer after merging all the adapters
      final FieldTypeInfo.MutableTypeSet rootTypes = mergedFields.get(NestedPathFinder.JSON_PATH_ROOT);
      final boolean rootOnly = mergedFields.size() == 1 && rootTypes != null;

      final ColumnType explicitType;
      if (castToType != null && (castToType.isPrimitive() || castToType.isPrimitiveArray())) {
        explicitType = castToType;
      } else {
        explicitType = null;
      }

      // for backwards compat; remove this constant handling in druid 28 along with
      // indexSpec.optimizeJsonConstantColumns in favor of always writing constant columns
      // we also handle the numMergeIndex == 0 here, which also indicates that the column is a null constant
      if (explicitType == null && !forceNested && ((isConstant && constantValue == null) || numMergeIndex == 0)) {
        logicalType = ColumnType.STRING;
        serializer = new ScalarStringColumnSerializer(
            outputName,
            columnFormatSpec,
            segmentWriteOutMedium,
            closer
        );
      } else if (explicitType != null || (!forceNested && rootOnly && rootTypes.getSingleType() != null)) {
        logicalType = explicitType != null ? explicitType : rootTypes.getSingleType();
        // empty arrays can be missed since they don't have a type, so handle them here
        if (!logicalType.isArray() && hasArrays) {
          logicalType = ColumnTypeFactory.getInstance().ofArray(logicalType);
        }
        switch (logicalType.getType()) {
          case LONG:
            serializer = new ScalarLongColumnSerializer(
                outputName,
                columnFormatSpec,
                segmentWriteOutMedium,
                closer
            );
            break;
          case DOUBLE:
            serializer = new ScalarDoubleColumnSerializer(
                outputName,
                columnFormatSpec,
                segmentWriteOutMedium,
                closer
            );
            break;
          case STRING:
            serializer = new ScalarStringColumnSerializer(
                outputName,
                columnFormatSpec,
                segmentWriteOutMedium,
                closer
            );
            break;
          case ARRAY:
            serializer = new VariantColumnSerializer(
                outputName,
                logicalType,
                null,
                columnFormatSpec,
                segmentWriteOutMedium,
                closer
            );
            break;
          default:
            throw DruidException.defensive(
                "How did we get here? Column [%s] with type [%s] does not have specialized serializer",
                name,
                logicalType
            );
        }
      } else if (!forceNested && rootOnly) {
        // mixed type column, but only root path, we can use VariantArrayColumnSerializer
        // pick the least restrictive type for the logical type
        isVariantType = true;
        variantTypeByte = rootTypes.getByteValue();
        logicalType = ColumnType.leastRestrictiveType(FieldTypeInfo.convertToSet(rootTypes.getByteValue()));
        // empty arrays can be missed since they don't have a type, so handle them here
        if (!logicalType.isArray() && hasArrays) {
          logicalType = ColumnTypeFactory.getInstance().ofArray(logicalType);
        }
        serializer = new VariantColumnSerializer(
            outputName,
            null,
            variantTypeByte,
            columnFormatSpec,
            segmentWriteOutMedium,
            closer
        );
      } else {
        // all the bells and whistles
        logicalType = ColumnType.NESTED_DATA;
        serializer = new NestedDataColumnSerializer(
            outputName,
            columnFormatSpec,
            segmentWriteOutMedium,
            closer
        );
      }

      serializer.openDictionaryWriter(segmentBaseDir);
      serializer.serializeFields(mergedFields);

      int stringCardinality;
      int longCardinality;
      int doubleCardinality;
      int arrayCardinality;
      if (numMergeIndex == 1) {
        serializeDictionaries(
            sortedLookup.getSortedStrings(),
            sortedLookup.getSortedLongs(),
            sortedLookup.getSortedDoubles(),
            () -> new ArrayDictionaryMergingIterator(
                sortedArrayLookups,
                serializer.getDictionaryIdLookup()
            )
        );
        stringCardinality = sortedLookup.getStringCardinality();
        longCardinality = sortedLookup.getLongCardinality();
        doubleCardinality = sortedLookup.getDoubleCardinality();
        arrayCardinality = sortedLookup.getArrayCardinality();
      } else {
        final SimpleDictionaryMergingIterator<String> stringIterator = new SimpleDictionaryMergingIterator<>(
            sortedLookups,
            STRING_MERGING_COMPARATOR
        );
        final SimpleDictionaryMergingIterator<Long> longIterator = new SimpleDictionaryMergingIterator<>(
            sortedLongLookups,
            LONG_MERGING_COMPARATOR
        );
        final SimpleDictionaryMergingIterator<Double> doubleIterator = new SimpleDictionaryMergingIterator<>(
            sortedDoubleLookups,
            DOUBLE_MERGING_COMPARATOR
        );
        final ArrayDictionaryMergingIterator arrayIterator = new ArrayDictionaryMergingIterator(
            sortedArrayLookups,
            serializer.getDictionaryIdLookup()
        );
        serializeDictionaries(
            () -> stringIterator,
            () -> longIterator,
            () -> doubleIterator,
            () -> arrayIterator
        );
        stringCardinality = stringIterator.getCardinality();
        longCardinality = longIterator.getCardinality();
        doubleCardinality = doubleIterator.getCardinality();
        arrayCardinality = arrayIterator.getCardinality();
      }
      // open main serializer after dictionaries have been serialized. we can't do this earlier since we don't know
      // dictionary cardinalities until after merging them, and we need to know that to configure compression and such
      // which depend on knowing the highest value
      serializer.open();

      log.debug(
          "Completed dim[%s] conversions with string cardinality[%,d], long cardinality[%,d], double cardinality[%,d], array cardinality[%,d] in %,d millis.",
          name,
          stringCardinality,
          longCardinality,
          doubleCardinality,
          arrayCardinality,
          System.currentTimeMillis() - dimStartTime
      );
    }
    catch (IOException ioe) {
      log.error(ioe, "Failed to merge dictionary for column [%s]", name);
      throw ioe;
    }
  }

  private void serializeDictionaries(
      Iterable<String> strings,
      Iterable<Long> longs,
      Iterable<Double> doubles,
      Iterable<int[]> arrays
  ) throws IOException
  {
    if (segmentBloomFilterBytes == 0 || !(serializer instanceof ScalarStringColumnSerializer)) {
      serializer.serializeDictionaries(strings, longs, doubles, arrays);
      return;
    }

    final SegmentBloomFilter.Builder builder = new SegmentBloomFilter.Builder(name, segmentBloomFilterBytes);
    serializer.serializeDictionaries(builder.addDictionaryValues(strings), longs, doubles, arrays);
    segmentBloomFilter = builder.buildIfUseful();
  }

  @Override
  public ColumnValueSelector convertSortedSegmentRowValuesToMergedRowValues(
      int segmentIndex,
      ColumnValueSelector source
  )
  {
    return source;
  }

  @Override
  public void processMergedRow(ColumnValueSelector selector) throws IOException
  {
    serializer.serialize(selector);
  }

  @Override
  public void writeIndexes(@Nullable List<IntBuffer> segmentRowNumConversions)
  {
    // fields write their own indexes
  }

  @Override
  public boolean hasOnlyNulls()
  {
    // we handle this internally using a constant column instead of using the generic null part serde
    return false;
  }

  @Override
  public ColumnDescriptor makeColumnDescriptor()
  {
    ColumnDescriptor.Builder descriptorBuilder = ColumnDescriptor.builder();

    final NestedCommonFormatColumnPartSerde partSerde =
        NestedCommonFormatColumnPartSerde.serializerBuilder()
                                         .withLogicalType(logicalType)
                                         .withHasNulls(serializer.hasNulls())
                                         .isVariantType(isVariantType)
                                         .withEnforceLogicalType(castToType != null)
                                         .withByteOrder(ByteOrder.nativeOrder())
                                         .withColumnFormatSpec(columnFormatSpec)
                                         // for backwards compatibility keep writing this for now
                                         .withBitmapSerdeFactory(columnFormatSpec.getBitmapEncoding())
                                         .withSerializer(serializer)
                                         .build();
    descriptorBuilder.setValueType(ValueType.COMPLEX) // this doesn't really matter... you could say.. its complicated..
                     .setHasMultipleValues(false)
                     .addSerde(partSerde);
    return descriptorBuilder.build();
  }

  protected DictionaryIdLookup getIdLookup()
  {
    return serializer.getDictionaryIdLookup();
  }

  @Override
  public void attachParent(DimensionMergerV9 parent, List<IndexableAdapter> projectionAdapters) throws IOException
  {
    DruidException.conditionalDefensive(
        parent instanceof AutoTypeColumnMerger,
        "Projection parent dimension must be same type, got [%s]",
        parent.getClass()
    );
    AutoTypeColumnMerger autoParent = (AutoTypeColumnMerger) parent;
    logicalType = autoParent.logicalType;
    isVariantType = autoParent.isVariantType;
    if (autoParent.serializer instanceof ScalarStringColumnSerializer) {
      serializer = new ScalarStringColumnSerializer(
          outputName,
          columnFormatSpec,
          segmentWriteOutMedium,
          closer
      );
    } else if (autoParent.serializer instanceof ScalarLongColumnSerializer) {
      serializer = new ScalarLongColumnSerializer(
          outputName,
          columnFormatSpec,
          segmentWriteOutMedium,
          closer
      );
    } else if (autoParent.serializer instanceof ScalarDoubleColumnSerializer) {
      serializer = new ScalarDoubleColumnSerializer(
          outputName,
          columnFormatSpec,
          segmentWriteOutMedium,
          closer
      );
    } else if (autoParent.serializer instanceof VariantColumnSerializer) {
      if (autoParent.isVariantType) {
        serializer = new VariantColumnSerializer(
            outputName,
            null,
            variantTypeByte,
            columnFormatSpec,
            segmentWriteOutMedium,
            closer
        );
      } else {
        serializer = new VariantColumnSerializer(
            outputName,
            logicalType,
            null,
            columnFormatSpec,
            segmentWriteOutMedium,
            closer
        );
      }
    } else {
      NestedDataColumnSerializer nestedSerializer = new NestedDataColumnSerializer(
          outputName,
          columnFormatSpec,
          segmentWriteOutMedium,
          closer
      );
      // need to set dictionaries before can open field writers, it is harmless that it is set again later
      nestedSerializer.setDictionaryIdLookup(autoParent.getIdLookup());
      nestedSerializer.setFieldsAndOpenWriters((NestedDataColumnSerializer) autoParent.serializer);
      serializer = nestedSerializer;
    }

    serializer.setDictionaryIdLookup(autoParent.getIdLookup());
    serializer.open();
  }

  public static class ArrayDictionaryMergingIterator implements Iterator<int[]>
  {
    private static final Comparator<PeekingIterator<int[]>> PEEKING_ITERATOR_COMPARATOR =
        (lhs, rhs) -> FrontCodedIntArrayIndexedWriter.ARRAY_COMPARATOR.compare(lhs.peek(), rhs.peek());

    protected final PriorityQueue<PeekingIterator<int[]>> pQueue;
    private final Iterable<Object[]>[] dimValueLookups;
    private final DictionaryIdLookup idLookup;

    protected int counter;
    private boolean initialized;

    public ArrayDictionaryMergingIterator(Iterable<Object[]>[] dimValueLookups, DictionaryIdLookup idLookup)
    {
      this.pQueue = new PriorityQueue<>(PEEKING_ITERATOR_COMPARATOR);
      this.dimValueLookups = dimValueLookups;
      this.idLookup = idLookup;
    }

    private void initialize()
    {
      // we initialize lazily because the global id lookup might not be populated because the lower dictionary mergers
      // have not been iterated yet, so wait until we iterate this one while serializing to populate it
      for (Iterable<Object[]> dimValueLookup : dimValueLookups) {
        if (dimValueLookup == null) {
          continue;
        }
        final PeekingIterator<int[]> iter = Iterators.peekingIterator(
            new IdLookupArrayIterator(idLookup, dimValueLookup.iterator())
        );
        if (iter.hasNext()) {
          pQueue.add(iter);
        }
      }
      initialized = true;
    }

    @Override
    public boolean hasNext()
    {
      if (!initialized) {
        initialize();
      }
      return !pQueue.isEmpty();
    }

    @Override
    public int[] next()
    {
      if (!initialized) {
        initialize();
      }
      PeekingIterator<int[]> smallest = pQueue.remove();
      if (smallest == null) {
        throw new NoSuchElementException();
      }
      final int[] value = smallest.next();
      if (smallest.hasNext()) {
        pQueue.add(smallest);
      }

      while (!pQueue.isEmpty() && Arrays.equals(value, pQueue.peek().peek())) {
        PeekingIterator<int[]> same = pQueue.remove();
        same.next();
        if (same.hasNext()) {
          pQueue.add(same);
        }
      }
      counter++;

      return value;
    }

    public int getCardinality()
    {
      return counter;
    }

  }

  public static class IdLookupArrayIterator implements Iterator<int[]>
  {
    private final DictionaryIdLookup idLookup;
    private final Iterator<Object[]> delegate;

    public IdLookupArrayIterator(
        DictionaryIdLookup idLookup,
        Iterator<Object[]> delegate
    )
    {
      this.idLookup = idLookup;
      this.delegate = delegate;
    }

    @Override
    public boolean hasNext()
    {
      return delegate.hasNext();
    }

    @Override
    public int[] next()
    {
      final Object[] next = delegate.next();
      if (next == null) {
        return null;
      }
      final int[] globalIds = new int[next.length];
      for (int i = 0; i < next.length; i++) {
        if (next[i] == null) {
          globalIds[i] = 0;
        } else if (next[i] instanceof String) {
          globalIds[i] = idLookup.lookupString((String) next[i]);
        } else if (next[i] instanceof Long) {
          globalIds[i] = idLookup.lookupLong((Long) next[i]);
        } else if (next[i] instanceof Double) {
          globalIds[i] = idLookup.lookupDouble((Double) next[i]);
        } else {
          globalIds[i] = -1;
        }
        Preconditions.checkArgument(
            globalIds[i] >= 0,
            "unknown global id [%s] for value [%s]",
            globalIds[i],
            next[i]
        );
      }
      return globalIds;
    }
  }
}
