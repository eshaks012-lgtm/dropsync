package com.dropsync.android

import android.content.Context
import androidx.room.Dao
import androidx.room.Database
import androidx.room.Entity
import androidx.room.ForeignKey
import androidx.room.Index
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.PrimaryKey
import androidx.room.Query
import androidx.room.Room
import androidx.room.RoomDatabase

@Entity(
    tableName = "transfers",
    indices = [Index(value = ["sessionKey"], unique = true)],
)
data class TransferRecord(
    @PrimaryKey val id: String,
    val direction: String,
    val relativePath: String,
    val sizeBytes: Long,
    val chunkSize: Int,
    val totalChunks: Long,
    val fileSha256: String,
    val conflictPolicy: String,
    val status: String,
    val sessionKey: String? = null,
    val remoteUrl: String? = null,
    val treeUri: String? = null,
    val finalizedUri: String? = null,
    val createdAtMillis: Long = System.currentTimeMillis(),
)

@Entity(
    tableName = "committed_chunks",
    primaryKeys = ["transferId", "chunkIndex"],
    foreignKeys = [
        ForeignKey(
            entity = TransferRecord::class,
            parentColumns = ["id"],
            childColumns = ["transferId"],
            onDelete = ForeignKey.CASCADE,
        ),
    ],
    indices = [Index("transferId")],
)
data class CommittedChunkRecord(
    val transferId: String,
    val chunkIndex: Long,
    val length: Long,
    val sha256: String,
)

@Dao
interface TransferDao {
    @Insert(onConflict = OnConflictStrategy.REPLACE)
    fun putTransfer(transfer: TransferRecord)

    @Query("SELECT * FROM transfers WHERE id = :id LIMIT 1")
    fun transfer(id: String): TransferRecord?

    @Query("SELECT * FROM transfers WHERE sessionKey = :sessionKey LIMIT 1")
    fun transferForSession(sessionKey: String): TransferRecord?

    @Query("SELECT * FROM committed_chunks WHERE transferId = :transferId AND chunkIndex = :index LIMIT 1")
    fun committedChunk(transferId: String, index: Long): CommittedChunkRecord?

    @Query("SELECT chunkIndex FROM committed_chunks WHERE transferId = :transferId ORDER BY chunkIndex")
    fun committedChunkIndexes(transferId: String): List<Long>

    @Insert(onConflict = OnConflictStrategy.ABORT)
    fun putCommittedChunk(chunk: CommittedChunkRecord)

    @Query("UPDATE transfers SET status = :status, finalizedUri = :finalizedUri WHERE id = :id")
    fun updateFinalization(id: String, status: String, finalizedUri: String?)

    @Query("DELETE FROM transfers WHERE id = :id")
    fun deleteTransfer(id: String)
}

@Database(
    entities = [TransferRecord::class, CommittedChunkRecord::class],
    version = 1,
    exportSchema = false,
)
abstract class TransferDatabase : RoomDatabase() {
    abstract fun transfers(): TransferDao

    companion object {
        @Volatile
        private var instance: TransferDatabase? = null

        fun get(context: Context): TransferDatabase =
            instance ?: synchronized(this) {
                instance ?: Room.databaseBuilder(
                    context.applicationContext,
                    TransferDatabase::class.java,
                    "dropsync.db",
                ).build().also { instance = it }
            }
    }
}
