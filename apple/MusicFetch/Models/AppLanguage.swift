import Foundation
import os

/// App display language: follow macOS, or override with English or Simplified Chinese.
nonisolated enum AppLanguage: String, CaseIterable, Identifiable, Sendable {
    case system
    case english = "en"
    case chineseSimplified = "zh-Hans"

    var id: String { rawValue }

    /// Explicit BCP-47 identifier, or `nil` when following the system language.
    var localeIdentifier: String? {
        switch self {
        case .system: nil
        case .english: "en"
        case .chineseSimplified: "zh-Hans"
        }
    }

    /// Endonym shown in the language picker so users can always recognize their language.
    var nativeName: String {
        switch self {
        case .system: Copy.languageSystem
        case .english: "English"
        case .chineseSimplified: "简体中文"
        }
    }

    /// Resolve a system preferred-languages list to a supported app language.
    static func resolveSystem(preferredLanguages: [String] = Locale.preferredLanguages) -> AppLanguage {
        for tag in preferredLanguages {
            let lower = tag.replacingOccurrences(of: "_", with: "-").lowercased()
            if lower == "zh" || lower.hasPrefix("zh-") {
                return .chineseSimplified
            }
            if lower == "en" || lower.hasPrefix("en-") {
                return .english
            }
        }
        return .english
    }
}

/// Thread-safe runtime locale and localization lookup used by `Copy` and `Format`.
nonisolated enum AppLocale {
    @TaskLocal static var taskOverride: AppLanguage?
    private static let state = OSAllocatedUnfairLock(initialState: loadInitial())

    private static func loadInitial() -> AppLanguage {
        let raw = UserDefaults.standard.string(forKey: PreferenceKey.appLanguage)
        return raw.flatMap(AppLanguage.init(rawValue:)) ?? .system
    }

    static var currentLanguage: AppLanguage {
        taskOverride ?? state.withLock { $0 }
    }

    static var resolvedLanguage: AppLanguage {
        let selected = currentLanguage
        return selected == .system ? AppLanguage.resolveSystem() : selected
    }

    static var locale: Locale {
        locale(for: currentLanguage)
    }

    static func locale(for language: AppLanguage) -> Locale {
        if let id = language.localeIdentifier {
            return Locale(identifier: id)
        }
        return Locale.autoupdatingCurrent
    }

    /// Updates the active language immediately and optionally persists it to `UserDefaults`.
    static func set(_ language: AppLanguage, persist: Bool = true, defaults: UserDefaults = .standard) {
        state.withLock { $0 = language }
        guard persist else { return }
        if language == .system {
            defaults.removeObject(forKey: PreferenceKey.appLanguage)
            defaults.removeObject(forKey: "AppleLanguages")
        } else {
            defaults.set(language.rawValue, forKey: PreferenceKey.appLanguage)
            if let id = language.localeIdentifier {
                defaults.set([id], forKey: "AppleLanguages")
            }
        }
    }

    /// Bundle for the currently active language (`en.lproj` or `zh-Hans.lproj`).
    static var bundle: Bundle {
        bundle(for: resolvedLanguage)
    }

    static func bundle(for language: AppLanguage) -> Bundle {
        let lproj = language == .chineseSimplified ? "zh-Hans" : "en"
        if let path = Bundle.main.path(forResource: lproj, ofType: "lproj"),
            let localized = Bundle(path: path)
        {
            return localized
        }
        return .main
    }

    static func string(_ key: String) -> String {
        bundle.localizedString(forKey: key, value: key, table: "Localizable")
    }

    static func format(_ key: String, _ args: CVarArg...) -> String {
        let template = string(key)
        return String(format: template, locale: locale, arguments: args)
    }
}
