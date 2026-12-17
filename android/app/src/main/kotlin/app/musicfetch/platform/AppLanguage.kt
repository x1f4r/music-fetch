package app.musicfetch.platform

import android.annotation.SuppressLint
import android.app.Activity
import android.app.LocaleManager
import android.content.Context
import android.content.res.Configuration
import android.content.res.Resources
import android.os.Build
import android.os.LocaleList
import androidx.core.content.edit
import app.musicfetch.R
import app.musicfetch.notify.Notifications
import java.util.Locale

/**
 * In-app language preference: follow the system locale, or force English or Simplified Chinese.
 *
 * Android 13+ (API 33+) delegates to the platform [LocaleManager] so changes stay in sync with
 * System Settings › App languages and automatically apply to every activity, service and widget.
 * Android 10–12 (API 29–32) stores the choice in SharedPreferences and applies it via
 * [AppLanguageStore.wrapContext] and [Activity.recreate].
 */
enum class AppLanguage(
    val storageTag: String,
    val localeTag: String?,
    val labelRes: Int,
) {
    System("system", null, R.string.settings_language_system),
    English("en", "en", R.string.settings_language_english),
    ChineseSimplified("zh-Hans", "zh-Hans", R.string.settings_language_zh_hans);

    companion object {
        /** Parse a stored preference tag or single BCP-47 tag. */
        fun fromTag(tag: String?): AppLanguage {
            val normalized = tag?.trim()?.replace('_', '-')?.lowercase(Locale.ROOT).orEmpty()
            return when {
                normalized.isEmpty() || normalized == "system" -> System
                normalized == "zh" || normalized.startsWith("zh-") -> ChineseSimplified
                normalized == "en" || normalized.startsWith("en-") -> English
                else -> System
            }
        }

        /** Parse a comma-separated locale list string (from [LocaleList.toLanguageTags]). */
        fun fromLocaleListTags(tags: String?): AppLanguage {
            val first = tags?.split(',')?.firstOrNull { it.isNotBlank() }?.trim() ?: return System
            return fromTag(first)
        }
    }
}

object AppLanguageStore {
    private const val PREFS_NAME = "app_language"
    private const val KEY_LANGUAGE = "language"

    /** Current app language setting. */
    fun current(context: Context): AppLanguage {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val manager = context.getSystemService(LocaleManager::class.java)
            if (manager != null) {
                return AppLanguage.fromLocaleListTags(manager.applicationLocales.toLanguageTags())
            }
        }
        val stored = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE).getString(KEY_LANGUAGE, null)
        return AppLanguage.fromTag(stored)
    }

    /**
     * Apply [language]. On Android 13+ the system recreates active activities automatically;
     * on Android 10–12 [activity] is recreated explicitly so Compose reloads all resources.
     */
    @SuppressLint("ApplySharedPref")
    fun set(context: Context, language: AppLanguage, activity: Activity? = null) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val manager = context.getSystemService(LocaleManager::class.java)
            if (manager != null) {
                val locales = language.localeTag?.let { LocaleList.forLanguageTags(it) } ?: LocaleList.getEmptyLocaleList()
                manager.applicationLocales = locales
                Notifications.createChannels(localizedContext(context, language))
                return
            }
        }
        // Synchronous commit so attachBaseContext reads the new language immediately on recreate().
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE).edit(commit = true) {
            putString(KEY_LANGUAGE, language.storageTag)
        }
        val target = targetLocale(language)
        Locale.setDefault(target)
        applyLegacyAppResources(context.applicationContext, target)
        Notifications.createChannels(localizedContext(context, language))
        activity?.recreate()
    }

    /** Wrap a component's base context on Android 10–12; Android 13+ applies per-app locales itself. */
    fun wrapContext(base: Context): Context {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) return base
        val language = current(base)
        if (language == AppLanguage.System) return base
        val locale = targetLocale(language)
        Locale.setDefault(locale)
        val config = Configuration(base.resources.configuration)
        config.setLocales(LocaleList(locale))
        return base.createConfigurationContext(config)
    }

    /** Return a context configured for [language], useful for refreshing notification channels immediately. */
    fun localizedContext(context: Context, language: AppLanguage): Context {
        val locale = targetLocale(language)
        val config = Configuration(context.resources.configuration)
        config.setLocales(LocaleList(locale))
        return context.createConfigurationContext(config)
    }

    private fun targetLocale(language: AppLanguage): Locale {
        val tag = language.localeTag
        if (tag != null) return Locale.forLanguageTag(tag)
        val systemLocales = Resources.getSystem().configuration.locales
        return if (!systemLocales.isEmpty) systemLocales[0] else Locale.getDefault()
    }

    @Suppress("DEPRECATION")
    private fun applyLegacyAppResources(appContext: Context, locale: Locale) {
        val resources = appContext.resources
        val config = Configuration(resources.configuration)
        config.setLocales(LocaleList(locale))
        resources.updateConfiguration(config, resources.displayMetrics)
    }
}
