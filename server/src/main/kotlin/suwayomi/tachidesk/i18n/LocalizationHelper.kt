package suwayomi.tachidesk.i18n

import io.javalin.http.Context
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.util.Locale

object LocalizationHelper {
    // Supported language codes (lowercase), loaded lazily on first locale lookup.
    private val supportedLocalesLazy =
        lazy {
            val languages =
                Json
                    .decodeFromString<Languages>(
                        MR.files.languages_json.readText(),
                    ).langs
            languages.map { Locale.forLanguageTag(it) }
        }

    private val locales: List<Locale>
        get() = supportedLocalesLazy.value

    internal val isLoaded: Boolean
        get() = supportedLocalesLazy.isInitialized()

    @Serializable
    data class Languages(
        val langs: List<String>,
    )

    fun initialize() {
        // No-op: locales initializes lazily on first use.
    }

    fun getSupportedLocales(): List<String> = locales.map { it.displayLanguage }

    fun ctxToLocale(
        ctx: Context,
        langParam: String? = null,
    ): Locale {
        langParam?.trim()?.takeIf { it.isNotBlank() }?.lowercase()?.let {
            val locale = Locale.forLanguageTag(it).takeIf { it in locales }
            if (locale != null) {
                return locale
            }
        }
        val headerLang: String? = ctx.header("Accept-Language")
        return if (headerLang == null || headerLang.isEmpty()) {
            Locale.getDefault()
        } else {
            Locale.lookup(Locale.LanguageRange.parse(headerLang), locales) ?: Locale.getDefault()
        }
    }
}
