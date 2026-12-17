package app.musicfetch.platform

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class AppLanguageTest {
    @Test
    fun parsesSingleTags() {
        assertEquals(AppLanguage.System, AppLanguage.fromTag(null))
        assertEquals(AppLanguage.System, AppLanguage.fromTag(""))
        assertEquals(AppLanguage.System, AppLanguage.fromTag("system"))
        assertEquals(AppLanguage.English, AppLanguage.fromTag("en"))
        assertEquals(AppLanguage.English, AppLanguage.fromTag("en-US"))
        assertEquals(AppLanguage.English, AppLanguage.fromTag("en_GB"))
        assertEquals(AppLanguage.ChineseSimplified, AppLanguage.fromTag("zh"))
        assertEquals(AppLanguage.ChineseSimplified, AppLanguage.fromTag("zh-CN"))
        assertEquals(AppLanguage.ChineseSimplified, AppLanguage.fromTag("zh-Hans"))
        assertEquals(AppLanguage.ChineseSimplified, AppLanguage.fromTag("zh-Hans-CN"))
        assertEquals(AppLanguage.ChineseSimplified, AppLanguage.fromTag("zh_SG"))
        assertEquals(AppLanguage.System, AppLanguage.fromTag("fr-FR"))
    }

    @Test
    fun parsesLocaleListTags() {
        assertEquals(AppLanguage.System, AppLanguage.fromLocaleListTags(null))
        assertEquals(AppLanguage.System, AppLanguage.fromLocaleListTags(""))
        assertEquals(AppLanguage.ChineseSimplified, AppLanguage.fromLocaleListTags("zh-Hans,en-US"))
        assertEquals(AppLanguage.English, AppLanguage.fromLocaleListTags("en-GB,zh-CN"))
    }

    @Test
    fun exposesExpectedLocaleTags() {
        assertNull(AppLanguage.System.localeTag)
        assertEquals("en", AppLanguage.English.localeTag)
        assertEquals("zh-Hans", AppLanguage.ChineseSimplified.localeTag)
    }
}
