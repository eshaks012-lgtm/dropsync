package com.dropsync.android

import android.content.ContentResolver
import android.content.Context
import android.net.Uri
import android.provider.DocumentsContract
import android.provider.DocumentsContract.Document
import android.provider.OpenableColumns
import java.io.File
import java.io.FileInputStream
import java.io.IOException

internal object SafDocuments {
    private const val MAX_SCANNED_FILES = 100_000

    data class SourceFile(val uri: Uri, val relativePath: String, val declaredSize: Long)

    private data class Child(val id: String, val name: String, val mimeType: String, val size: Long)

    fun singleFile(resolver: ContentResolver, uri: Uri): SourceFile {
        val name = queryDisplayName(resolver, uri)
            ?: throw IOException("The selected document has no file name")
        val size = querySize(resolver, uri) ?: -1L
        return SourceFile(uri, name, size)
    }

    fun scanTree(resolver: ContentResolver, treeUri: Uri): List<SourceFile> {
        val rootId = DocumentsContract.getTreeDocumentId(treeUri)
        val result = ArrayList<SourceFile>()
        val visited = HashSet<String>()

        fun visit(parentId: String, prefix: String) {
            if (!visited.add(parentId)) return
            for (child in children(resolver, treeUri, parentId)) {
                val relativePath = if (prefix.isEmpty()) child.name else "$prefix/${child.name}"
                if (child.mimeType == Document.MIME_TYPE_DIR) {
                    visit(child.id, relativePath)
                } else {
                    TransferProtocol.validateRelativePath(relativePath)
                    result += SourceFile(
                        DocumentsContract.buildDocumentUriUsingTree(treeUri, child.id),
                        relativePath,
                        child.size,
                    )
                    if (result.size > MAX_SCANNED_FILES) {
                        throw IOException("Folder contains more than $MAX_SCANNED_FILES files")
                    }
                }
            }
        }

        visit(rootId, "")
        return result.sortedBy(SourceFile::relativePath)
    }

    fun destinationExists(resolver: ContentResolver, treeUri: Uri, relativePath: String): Boolean =
        findDestination(resolver, treeUri, relativePath) != null

    fun prepareDestination(
        resolver: ContentResolver,
        treeUri: Uri,
        relativePath: String,
        policy: String,
    ): Uri {
        val components = TransferProtocol.validateRelativePath(relativePath)
        val rootId = DocumentsContract.getTreeDocumentId(treeUri)
        var parentId = rootId

        for (component in components.dropLast(1)) {
            val existing = findChild(resolver, treeUri, parentId, component)
            parentId = when {
                existing == null -> DocumentsContract.getDocumentId(
                    DocumentsContract.createDocument(
                        resolver,
                        DocumentsContract.buildDocumentUriUsingTree(treeUri, parentId),
                        Document.MIME_TYPE_DIR,
                        component,
                    ) ?: throw IOException("Unable to create destination folder '$component'"),
                )
                existing.mimeType == Document.MIME_TYPE_DIR -> existing.id
                else -> throw IOException("A destination path component is not a folder")
            }
        }

        val fileName = components.last()
        val existing = findChild(resolver, treeUri, parentId, fileName)
        if (existing != null && existing.mimeType == Document.MIME_TYPE_DIR) {
            throw IOException("A folder already exists at the destination file path")
        }
        if (existing != null && policy == "fail") {
            throw DestinationConflictException()
        }
        if (existing != null && policy == "skip") {
            throw DestinationConflictException("Destination appeared after transfer creation")
        }

        val chosenName = if (existing != null && policy == "rename") {
            renamedName(resolver, treeUri, parentId, fileName)
        } else {
            fileName
        }
        val targetId = if (existing != null && policy == "overwrite") {
            existing.id
        } else {
            DocumentsContract.getDocumentId(
                DocumentsContract.createDocument(
                    resolver,
                    DocumentsContract.buildDocumentUriUsingTree(treeUri, parentId),
                    "application/octet-stream",
                    chosenName,
                ) ?: throw IOException("Unable to create destination file '$chosenName'"),
            )
        }
        return DocumentsContract.buildDocumentUriUsingTree(treeUri, targetId)
    }

    fun copyToDocument(resolver: ContentResolver, source: File, destination: Uri) {
        val output = resolver.openOutputStream(destination, "wt")
            ?: throw IOException("The selected SAF provider cannot open the destination for writing")
        FileInputStream(source).use { input ->
            output.use { target ->
                val buffer = ByteArray(TransferProtocol.HASH_BUFFER_SIZE)
                while (true) {
                    val read = input.read(buffer)
                    if (read < 0) break
                    if (read > 0) target.write(buffer, 0, read)
                }
                target.flush()
            }
        }
    }

    private fun findDestination(
        resolver: ContentResolver,
        treeUri: Uri,
        relativePath: String,
    ): Uri? {
        val components = TransferProtocol.validateRelativePath(relativePath)
        var parentId = DocumentsContract.getTreeDocumentId(treeUri)
        for (component in components.dropLast(1)) {
            val child = findChild(resolver, treeUri, parentId, component) ?: return null
            if (child.mimeType != Document.MIME_TYPE_DIR) return null
            parentId = child.id
        }
        val child = findChild(resolver, treeUri, parentId, components.last()) ?: return null
        return DocumentsContract.buildDocumentUriUsingTree(treeUri, child.id)
    }

    private fun renamedName(
        resolver: ContentResolver,
        treeUri: Uri,
        parentId: String,
        originalName: String,
    ): String {
        val dot = originalName.lastIndexOf('.')
        val stem = if (dot > 0) originalName.substring(0, dot) else originalName
        val extension = if (dot > 0) originalName.substring(dot) else ""
        for (suffix in 1..100_000) {
            val candidate = "$stem ($suffix)$extension"
            if (findChild(resolver, treeUri, parentId, candidate) == null) return candidate
        }
        throw IOException("Unable to choose a unique destination name")
    }

    private fun children(resolver: ContentResolver, treeUri: Uri, parentId: String): List<Child> {
        val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, parentId)
        val columns = arrayOf(
            Document.COLUMN_DOCUMENT_ID,
            Document.COLUMN_DISPLAY_NAME,
            Document.COLUMN_MIME_TYPE,
            Document.COLUMN_SIZE,
        )
        val result = ArrayList<Child>()
        resolver.query(childrenUri, columns, null, null, null)?.use { cursor ->
            val idColumn = cursor.getColumnIndexOrThrow(Document.COLUMN_DOCUMENT_ID)
            val nameColumn = cursor.getColumnIndexOrThrow(Document.COLUMN_DISPLAY_NAME)
            val typeColumn = cursor.getColumnIndexOrThrow(Document.COLUMN_MIME_TYPE)
            val sizeColumn = cursor.getColumnIndexOrThrow(Document.COLUMN_SIZE)
            while (cursor.moveToNext()) {
                val name = cursor.getString(nameColumn) ?: continue
                result += Child(
                    id = cursor.getString(idColumn),
                    name = name,
                    mimeType = cursor.getString(typeColumn) ?: "application/octet-stream",
                    size = if (cursor.isNull(sizeColumn)) -1L else cursor.getLong(sizeColumn),
                )
            }
        } ?: throw IOException("The selected SAF provider cannot list folder contents")
        return result
    }

    private fun findChild(
        resolver: ContentResolver,
        treeUri: Uri,
        parentId: String,
        name: String,
    ): Child? = children(resolver, treeUri, parentId).firstOrNull { it.name == name }

    private fun queryDisplayName(resolver: ContentResolver, uri: Uri): String? =
        resolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { cursor ->
            if (cursor.moveToFirst()) cursor.getString(0) else null
        }

    private fun querySize(resolver: ContentResolver, uri: Uri): Long? =
        resolver.query(uri, arrayOf(OpenableColumns.SIZE), null, null, null)?.use { cursor ->
            if (cursor.moveToFirst() && !cursor.isNull(0)) cursor.getLong(0) else null
        }
}

internal class DestinationConflictException(
    message: String = "Destination already exists",
) : IOException(message)
