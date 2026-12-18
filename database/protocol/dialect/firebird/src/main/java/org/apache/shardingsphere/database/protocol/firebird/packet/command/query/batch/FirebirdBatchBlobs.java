/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.shardingsphere.database.protocol.firebird.packet.command.query.batch;

import io.netty.buffer.ByteBuf;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.apache.shardingsphere.database.exception.core.exception.protocol.DatabaseProtocolException;
import org.apache.shardingsphere.database.exception.firebird.exception.protocol.BatchTooBigException;
import org.apache.shardingsphere.database.exception.firebird.exception.protocol.InvalidSegstrIdException;
import org.apache.shardingsphere.infra.annotation.HighFrequencyInvocation;
import org.apache.shardingsphere.infra.exception.ShardingSpherePreconditions;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.LongFunction;

/**
 * Temporary BLOB identifiers and data for a Firebird batch.
 */
@HighFrequencyInvocation
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
public final class FirebirdBatchBlobs {
    
    private final boolean blobColumn;
    
    private final boolean streaming;
    
    private final Map<Long, Long> registered = new HashMap<>();
    
    private final Map<Long, ByteArrayOutputStream> contents = new HashMap<>();
    
    private final FirebirdBatchBlobStream stream = new FirebirdBatchBlobStream();
    
    private @Nullable ByteArrayOutputStream current;
    
    @Getter
    private long size;
    
    void register(final long existingId, final long batchId) {
        checkBlobColumn();
        checkNewId(batchId);
        registered.put(batchId, existingId);
    }
    
    private void checkBlobColumn() {
        ShardingSpherePreconditions.checkState(blobColumn, () -> new DatabaseProtocolException("Batch has no BLOB column"));
    }
    
    private void checkNewId(final long id) {
        ShardingSpherePreconditions.checkState(0 != id && !contents.containsKey(id) && !registered.containsKey(id), () -> new DatabaseProtocolException("Invalid or duplicate batch BLOB ID"));
    }
    
    void setDefaultBpb(final ByteBuf buffer) {
        ShardingSpherePreconditions.checkState(0 == size, () -> new DatabaseProtocolException("Cannot set default BLOB parameters after BLOB data"));
        stream.setDefaultBpb(buffer);
    }
    
    void read(final ByteBuf data, final int statementHandle, final long bufferSize) {
        int length = data.getInt(data.readerIndex());
        if (0 == length) {
            return;
        }
        checkBlobColumn();
        ShardingSpherePreconditions.checkState(streaming, () -> new DatabaseProtocolException("Batch BLOB streaming is disabled"));
        int reserved = size + length > bufferSize ? stream.getDataLength(data) : length;
        ShardingSpherePreconditions.checkState(size + reserved <= bufferSize, () -> new BatchTooBigException(statementHandle, size, reserved, bufferSize));
        size += reserved;
        int consumed = stream.read(data, this);
        size -= reserved - consumed;
    }
    
    void start(final long id, final int bpbLength) {
        if (0 == id) {
            ShardingSpherePreconditions.checkState(null != current && 0 == bpbLength, () -> new DatabaseProtocolException("Invalid batch BLOB continuation"));
            return;
        }
        checkNewId(id);
        current = new ByteArrayOutputStream();
        contents.put(id, current);
    }
    
    void append(final int value) {
        current.write(value);
    }
    
    @SneakyThrows(IOException.class)
    void append(final ByteBuf data) {
        data.readBytes(current, data.readableBytes());
    }
    
    /**
     * Validate the stream before executing the batch.
     */
    public void checkComplete() {
        ShardingSpherePreconditions.checkState(stream.isComplete(), () -> new DatabaseProtocolException("Incomplete batch BLOB stream"));
    }
    
    /**
     * Create a resolver for single-use BLOB identifiers in one execution.
     *
     * @param resolver existing BLOB resolver for the executing transaction
     * @return batch BLOB resolver
     */
    public LongFunction<byte[]> createResolver(final LongFunction<byte[]> resolver) {
        Set<Long> used = new HashSet<>();
        return id -> resolve(id, resolver, used);
    }
    
    private byte[] resolve(final long id, final LongFunction<byte[]> resolver, final Set<Long> used) {
        if (0 == id || !streaming && !registered.containsKey(id)) {
            return resolver.apply(id);
        }
        ShardingSpherePreconditions.checkState(used.add(id), () -> new InvalidSegstrIdException(id));
        Long existingId = registered.get(id);
        if (null != existingId) {
            return resolver.apply(existingId);
        }
        ByteArrayOutputStream content = contents.get(id);
        ShardingSpherePreconditions.checkNotNull(content, () -> new InvalidSegstrIdException(id));
        return content.toByteArray();
    }
    
    void reset() {
        registered.clear();
        contents.clear();
        current = null;
        size = 0;
        stream.reset();
    }
}
