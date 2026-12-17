import Foundation
import MusicFetchCore
import Testing

@testable import MusicFetch

struct LocalizationTests {
    @Test func systemLocaleResolutionMatchesChineseAndEnglish() {
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["zh-Hans-CN", "en-US"]) == .chineseSimplified)
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["zh-CN"]) == .chineseSimplified)
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["zh-SG"]) == .chineseSimplified)
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["zh"]) == .chineseSimplified)
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["en-US", "zh-Hans"]) == .english)
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["fr-FR", "de-DE"]) == .english)
        #expect(AppLanguage.resolveSystem(preferredLanguages: ["fr-FR", "zh-Hans"]) == .chineseSimplified)
    }

    @Test func switchingLanguageUpdatesCopyAndFormatImmediately() throws {
        AppLocale.$taskOverride.withValue(.english) {
            #expect(Copy.idle == "Identify what's playing")
            #expect(Copy.openIn("Spotify") == "Open in Spotify")
            #expect(Copy.identified(3, of: 10) == "3 of 10 identified")
            #expect(Copy.language == "Language")
        }

        try AppLocale.$taskOverride.withValue(.chineseSimplified) {
            #expect(Copy.idle == "识别正在播放的音乐")
            #expect(Copy.openIn("Spotify") == "在 Spotify 中打开")
            #expect(Copy.identified(3, of: 10) == "已识别 3 / 10")
            #expect(Copy.language == "语言")
            #expect(Copy.languageSystem == "跟随系统")
            #expect(Copy.contextLink(at: "1:20", in: "Boiler Room") == "位于 Boiler Room 的 1:20")
            #expect(Copy.noMatch(.tooQuiet) == "声音太小，无法听清")
            #expect(Copy.soundsLike == "听起来像")
            #expect(Copy.speechNote(.unsupported, language: "de-DE") == "这台 Mac 无法在本地识别德语（德国）语音。")
            #expect(Copy.speechNote(.ready, language: "en-US") == "歌词文字在这台 Mac 上识别。")

            var calendar = Calendar(identifier: .gregorian)
            calendar.timeZone = try #require(TimeZone(identifier: "UTC"))
            let now = try #require(calendar.date(from: DateComponents(year: 2026, month: 10, day: 14, hour: 12)))
            let yesterday = try #require(calendar.date(byAdding: .day, value: -1, to: now))
            #expect(Format.dayHeader(now, now: now, calendar: calendar) == "今天")
            #expect(Format.dayHeader(yesterday, now: now, calendar: calendar) == "昨天")
        }
    }

    /// A key missing from a catalog shows as English text, so both must hold the same keys.
    @Test func catalogsHoldTheSameKeys() throws {
        func keys(_ language: AppLanguage) throws -> Set<String> {
            let url = try #require(AppLocale.bundle(for: language).url(forResource: "Localizable", withExtension: "strings"))
            let table = try #require(NSDictionary(contentsOf: url) as? [String: String])
            return Set(table.keys)
        }
        let english = try keys(.english)
        #expect(english.count > 250)
        #expect(try keys(.chineseSimplified) == english)
    }

    @Test func demoStateSupportsLanguageOverride() {
        var demo = DemoState(name: "tests")
        demo.language = .chineseSimplified
        let original = AppLocale.currentLanguage
        defer { AppLocale.set(original, persist: false) }

        let model = AppModel(demo: demo)
        #expect(model.language == .chineseSimplified)
        #expect(model.locale.identifier == "zh-Hans")

        model.setLanguage(.english)
        #expect(model.language == .english)
        #expect(model.locale.identifier == "en")
    }
}
