/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package app.komu.sources

import io.javalin.apibuilder.ApiBuilder.get
import io.javalin.apibuilder.ApiBuilder.path
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.Json
import suwayomi.tachidesk.server.JavalinSetup.Attribute
import suwayomi.tachidesk.server.JavalinSetup.getAttribute
import suwayomi.tachidesk.server.user.requireUser

/**
 * `GET /api/v1/komu/sources/known` — [KnownSources]: every source the
 * server can name, so the app can label library titles of an uninstalled
 * or unloadable extension. An older server answers 404, which the app
 * reads as "not supported".
 */
object KomuSourcesController {
    private val json = Json { encodeDefaults = true }

    fun register() {
        path("komu/sources/known") {
            get { context ->
                context.getAttribute(Attribute.TachideskUser).requireUser()
                context.contentType("application/json")
                context.result(encode(KnownSources.list()))
            }
        }
    }

    /** Every field is written, `extPkgName: null` included. */
    internal fun encode(sources: List<KnownSources.KnownSource>): String =
        json.encodeToString(ListSerializer(KnownSources.KnownSource.serializer()), sources)
}
