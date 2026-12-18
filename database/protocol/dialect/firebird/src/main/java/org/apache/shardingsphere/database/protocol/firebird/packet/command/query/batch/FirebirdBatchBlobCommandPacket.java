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
import lombok.Getter;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.FirebirdCommandPacket;
import org.apache.shardingsphere.database.protocol.firebird.packet.command.FirebirdCommandPacketType;
import org.apache.shardingsphere.database.protocol.firebird.payload.FirebirdPacketPayload;
import org.apache.shardingsphere.infra.annotation.HighFrequencyInvocation;

/**
 * BLOB registration, stream and default parameter commands for a Firebird batch.
 */
@HighFrequencyInvocation
public final class FirebirdBatchBlobCommandPacket extends FirebirdCommandPacket {
    
    private final FirebirdCommandPacketType type;
    
    @Getter
    private final int statementHandle;
    
    private final ByteBuf data;
    
    public FirebirdBatchBlobCommandPacket(final FirebirdCommandPacketType type, final FirebirdPacketPayload payload) {
        this.type = type;
        payload.skipReserved(4);
        statementHandle = payload.readInt4();
        data = FirebirdCommandPacketType.BATCH_SET_BPB == type ? payload.readBuffer() : payload.getByteBuf().slice();
    }
    
    /**
     * Apply the command to the batch.
     *
     * @param statement batch statement
     */
    public void applyTo(final FirebirdBatchStatement statement) {
        FirebirdBatchBlobs blobs = statement.getOrCreateBlobs();
        if (FirebirdCommandPacketType.BATCH_SET_BPB == type) {
            blobs.setDefaultBpb(data);
        } else if (FirebirdCommandPacketType.BATCH_REGBLOB == type) {
            blobs.register(data.readLong(), data.readLong());
        } else {
            blobs.read(data, statementHandle, statement.getBufferSize());
        }
    }
    
    @Override
    protected void write(final FirebirdPacketPayload payload) {
    }
}
