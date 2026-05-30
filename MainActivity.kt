package com.example.data

import androidx.room.Entity
import androidx.room.PrimaryKey

@Entity(tableName = "virtual_files")
data class VirtualFile(
    @PrimaryKey(autoGenerate = true) val id: Int = 0,
    val name: String,
    val sizeInBytes: Long,
    val type: String, // "document", "image", "video", "audio", "archive"
    val partition: String, // "local" or "peer"
    val content: String,
    val ownerDeviceName: String,
    val timestamp: Long = System.currentTimeMillis()
) {
    val formattedSize: String
        get() {
            if (sizeInBytes < 1024) return "$sizeInBytes B"
            val kb = sizeInBytes / 1024.0
            if (kb < 1024) return String.format("%.1f KB", kb)
            val mb = kb / 1024.0
            if (mb < 1024) return String.format("%.1f MB", mb)
            val gb = mb / 1024.0
            return String.format("%.1f GB", gb)
        }
}
