package suwayomi.tachidesk.manga.impl.util.storage

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.junit.jupiter.api.io.TempDir
import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ImageResponseLookupTest {
    @TempDir
    lateinit var tempDir: File

    private val dir: String
        get() = tempDir.absolutePath

    private fun file(name: String) = File(tempDir, name).apply { writeText("image") }

    @Test
    fun findsAnImageWithAKnownExtension() {
        file("1.webp")

        assertEquals("$dir/1.webp", ImageResponse.findFileNameStartingWith(dir, "1"))
    }

    @Test
    fun findsAnImageWithAnUnusualExtension() {
        file("1.bmp")

        assertEquals("$dir/1.bmp", ImageResponse.findFileNameStartingWith(dir, "1"))
    }

    @Test
    fun prefersASavedImageOverALeftoverTmpFile() {
        file("1.tmp")
        file("1.png")

        assertEquals("$dir/1.png", ImageResponse.findFileNameStartingWith(dir, "1"))
    }

    @Test
    fun findsALeftoverTmpFileSoItIsDownloadedAgain() {
        file("1.tmp")

        assertEquals("$dir/1.tmp", ImageResponse.findFileNameStartingWith(dir, "1"))
    }

    @Test
    fun doesNotMatchAnotherImageSharingThePrefix() {
        file("10.jpg")
        file("1-cover.jpg")

        assertNull(ImageResponse.findFileNameStartingWith(dir, "1"))
    }

    @Test
    fun ignoresADirectoryNamedLikeTheImage() {
        File(tempDir, "1.jpg").mkdir()
        file("1.png")

        assertEquals("$dir/1.png", ImageResponse.findFileNameStartingWith(dir, "1"))
    }

    @Test
    fun returnsNullWhenTheDirectoryDoesNotExist() {
        assertNull(ImageResponse.findFileNameStartingWith("$dir/missing", "1"))
    }

    @Test
    fun clearCachedImageRemovesAllMatchingVariantsAndLeavesOthersUntouched() {
        val png = file("1.png")
        val webp = file("1.webp")
        val tmp = file("1.tmp")
        val other = file("10.jpg")

        ImageResponse.clearCachedImage(dir, "1")

        assertFalse(png.exists())
        assertFalse(webp.exists())
        assertFalse(tmp.exists())
        assertTrue(other.exists())
    }

    @Test
    fun packageBaseNameLookupAndClearDoNotTouchSiblingPackageIcons() {
        val targetPng = file("org.example.reader.png")
        val targetTmp = file("org.example.reader.tmp")
        val sibling = file("org.example.reader.extra.png")

        assertEquals("$dir/org.example.reader.png", ImageResponse.findFileNameStartingWith(dir, "org.example.reader"))
        assertEquals("$dir/org.example.reader.extra.png", ImageResponse.findFileNameStartingWith(dir, "org.example.reader.extra"))

        ImageResponse.clearCachedImage(dir, "org.example.reader")

        assertFalse(targetPng.exists())
        assertFalse(targetTmp.exists())
        assertTrue(sibling.exists(), "sibling package icon must remain untouched")
        assertNull(ImageResponse.findFileNameStartingWith(dir, "org.example.reader"))
    }
}
