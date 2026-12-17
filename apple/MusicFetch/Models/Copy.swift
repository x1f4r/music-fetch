import Foundation
import MusicFetchCore

/// User-facing strings (docs/design/DESIGN.md §7). The UI maps engine enums to these;
/// it never shows engine strings except a failure message without a mapping.
nonisolated enum Copy {
    // MARK: Listen stage

    static var idle: String { AppLocale.string("Identify what's playing") }
    static var listening: String { AppLocale.string("Listening") }
    static var moveCloser: String { AppLocale.string("Move closer to the sound") }
    static var humStart: String { AppLocale.string("Hum, whistle or sing") }
    static var keepGoing: String { AppLocale.string("Keep going") }
    static var matching: String { AppLocale.string("Matching") }
    static var resolving: String { AppLocale.string("Resolving link") }
    static var downloading: String { AppLocale.string("Downloading") }
    static var preparing: String { AppLocale.string("Preparing") }
    static var drop: String { AppLocale.string("Drop to identify") }
    static var captureSilent: String { AppLocale.string("This app blocks audio capture. Use the microphone instead.") }
    static var offline: String { AppLocale.string("You're offline. Saved to identify later.") }
    static var microphoneOff: String { AppLocale.string("Microphone access is off.") }
    static var systemAudioPrePrompt: String { AppLocale.string("macOS will ask to allow system audio recording.") }
    static var speechPrePrompt: String { AppLocale.string("To search the words you sing, macOS will ask to allow speech recognition.") }

    static func rateLimited(seconds: Int) -> String {
        AppLocale.format("Too many requests. Trying again in %lld s.", seconds)
    }

    static func noMatch(_ reason: NoMatchReason) -> String {
        switch reason {
        case .notFound: AppLocale.string("No match found")
        case .tooQuiet: AppLocale.string("Too quiet to hear")
        case .noisy: AppLocale.string("Too noisy to hear the music")
        case .tooShort: AppLocale.string("Too short to tell")
        case .mostlySpeech: AppLocale.string("Mostly talking, not music")
        case .captureSilent: captureSilent
        }
    }

    /// State-line text for a failure. Codes with fixed copy ignore `message`.
    static func failure(_ code: ErrorCode, message: String?) -> String {
        switch code {
        case .unsupportedLink: AppLocale.string("This link isn't supported.")
        case .mediaUnavailable: AppLocale.string("This video isn't available.")
        case .network: AppLocale.string("Couldn't reach the server.")
        case .rateLimited: AppLocale.string("Too many requests. Try again in a minute.")
        case .decode: AppLocale.string("Couldn't read this file.")
        case .indexUnavailable: AppLocale.string("The melody library isn't installed.")
        case .invalidInput:
            // The engine's validation messages are short user-facing sentences.
            message.flatMap { $0.isEmpty ? nil : $0 } ?? AppLocale.string("Something went wrong.")
        case .storage, .platform, .internal: AppLocale.string("Something went wrong.")
        }
    }

    // MARK: Actions

    static var tryAgain: String { AppLocale.string("Try again") }
    static var humIt: String { AppLocale.string("Hum it") }
    static var typeLyric: String { AppLocale.string("Type a lyric") }
    static var useMicrophone: String { AppLocale.string("Use Microphone") }
    static var continueAction: String { AppLocale.string("Continue") }
    static var openSystemSettings: String { AppLocale.string("Open System Settings") }
    static var stop: String { AppLocale.string("Stop") }

    // MARK: Sources

    static var microphone: String { AppLocale.string("Microphone") }
    static var thisMac: String { AppLocale.string("This Mac") }
    static var hum: String { AppLocale.string("Hum") }
    /// The Listen menus: one item per method.
    static var listenWithMicrophone: String { AppLocale.string("Listen with Microphone") }
    static var listenToThisMac: String { AppLocale.string("Listen to This Mac") }
    static var humWhistleOrSing: String { AppLocale.string("Hum, Whistle or Sing") }

    // MARK: Results

    static func openIn(_ name: String) -> String {
        AppLocale.format("Open in %@", name)
    }

    /// A provider in the "Open in" menus; search links are marked.
    static func menuTitle(for link: ProviderLink, custom: CustomProvider) -> String {
        let name = name(of: link.provider, custom: custom)
        return link.isSearch ? AppLocale.format("%@ (search)", name) : name
    }

    static var searchWeb: String { AppLocale.string("Search the web") }

    static func contextLink(at cue: String, in title: String) -> String {
        AppLocale.format("At %1$@ in %2$@", cue, title)
    }

    static func contextFile(_ name: String) -> String {
        AppLocale.format("From %@", name)
    }

    static func matchedBy(_ source: EvidenceSource, afterSeconds: Int?) -> String {
        switch source {
        case .shazam:
            if let afterSeconds { AppLocale.format("Shazam, after %lld s", afterSeconds) } else { AppLocale.string("Shazam") }
        case .audD: AppLocale.string("AudD")
        case .acrCloud, .acrHumming: AppLocale.string("ACRCloud")
        case .melody: AppLocale.string("Melody")
        case .lyrics: AppLocale.string("Sung lyrics")
        case .metadata: AppLocale.string("Link metadata")
        case .pageHint: AppLocale.string("Page attribution only")
        case .user: AppLocale.string("You")
        }
    }

    static func matchedBy(_ sources: [CandidateSource]) -> String {
        var names: [String] = []
        for source in sources.sorted(by: { $0.score > $1.score }) {
            let name: String =
                switch source.kind {
                case .melody: AppLocale.string("Melody")
                case .lyrics: AppLocale.string("Sung lyrics")
                case .acrHumming: AppLocale.string("ACRCloud")
                case .fingerprint: AppLocale.string("Shazam")
                }
            if !names.contains(name) { names.append(name) }
        }
        return names.formatted(.list(type: .and).locale(AppLocale.locale))
    }

    // MARK: Tiers

    static func tier(_ tier: CandidateTier) -> String {
        switch tier {
        case .strong: AppLocale.string("Strong")
        case .possible: AppLocale.string("Possible")
        case .longShot: AppLocale.string("Long shot")
        }
    }

    static func tier(_ tier: Tier) -> String {
        switch tier {
        case .confirmed: AppLocale.string("Confirmed")
        case .likely: AppLocale.string("Likely")
        case .possible: AppLocale.string("Possible")
        case .unknown: AppLocale.string("ID")
        }
    }

    // MARK: Mix

    static func eta(milliseconds: UInt64?) -> String {
        guard let milliseconds else { return AppLocale.string("Analyzing") }
        if milliseconds < 60_000 { return AppLocale.string("Less than a minute left") }
        let minutes = Int((Double(milliseconds) / 60_000).rounded(.up))
        return AppLocale.format("About %lld min left", minutes)
    }

    static func identified(_ identified: Int, of total: Int) -> String {
        AppLocale.format("%1$lld of %2$lld identified", identified, total)
    }

    static func identifiedOnly(_ count: Int) -> String {
        AppLocale.format("%lld identified", count)
    }

    static func stopped(_ count: Int) -> String {
        AppLocale.format("Stopped · %lld identified", count)
    }

    static func tracksSoFar(_ count: Int) -> String {
        AppLocale.format("%lld tracks so far", count)
    }

    /// "Evidence" row of a mix segment. One loose-skew Shazam match (confidence 0.72)
    /// reads as pitch-shifted.
    static func evidence(_ evidence: [Evidence], confidence: Float) -> String {
        let shazam = evidence.filter { $0.source == .shazam }
        if shazam.count >= 2 { return AppLocale.format("%lld Shazam matches", shazam.count) }
        if let acr = evidence.first(where: { $0.source == .acrCloud }) {
            return AppLocale.format("ACRCloud, score %lld", Int((acr.score * 100).rounded()))
        }
        if shazam.count == 1 {
            return confidence >= 0.85 ? AppLocale.string("1 Shazam match") : AppLocale.string("1 Shazam match, pitch-shifted")
        }
        if let first = evidence.first { return matchedBy(first.source, afterSeconds: nil) }
        return AppLocale.string("Page attribution only")
    }

    static func openSource(site: String, cue: String) -> String {
        AppLocale.format("%1$@ at %2$@", site, cue)
    }

    // MARK: Services

    /// A provider's display name; the custom provider shows the name the user gave it.
    static func name(of provider: Provider, custom: CustomProvider) -> String {
        switch provider {
        case .service(let service): name(of: service)
        case .custom: custom.trimmedName.isEmpty ? customProvider : custom.trimmedName
        }
    }

    static var customProvider: String { AppLocale.string("Custom") }

    static func name(of service: Service) -> String {
        switch service {
        case .spotify: "Spotify"
        case .appleMusic: "Apple Music"
        case .youTubeMusic: "YouTube Music"
        case .youTube: "YouTube"
        case .deezer: "Deezer"
        case .tidal: "Tidal"
        case .amazonMusic: "Amazon Music"
        case .soundCloud: "SoundCloud"
        case .bandcamp: "Bandcamp"
        case .mixcloud: "Mixcloud"
        case .vimeo: "Vimeo"
        case .tikTok: "TikTok"
        case .instagram: "Instagram"
        case .facebook: "Facebook"
        case .x: "X"
        case .reddit: "Reddit"
        case .twitch: "Twitch"
        case .shazam: "Shazam"
        case .genius: "Genius"
        case .qobuz: "Qobuz"
        case .pandora: "Pandora"
        case .audiomack: "Audiomack"
        case .anghami: "Anghami"
        case .jioSaavn: "JioSaavn"
        case .boomplay: "Boomplay"
        case .kkbox: "KKBOX"
        case .yandexMusic: "Yandex Music"
        case .netEaseMusic: "NetEase Cloud Music"
        case .lastFm: "Last.fm"
        case .web: AppLocale.string("Web")
        }
    }

    // MARK: Accessibility

    static func found(_ track: Track) -> String {
        AppLocale.format("Found %1$@ by %2$@", track.title, track.artist)
    }

    static func possibleMatches(_ candidates: [Candidate]) -> String {
        guard let best = candidates.first else { return noMatch(.notFound) }
        return AppLocale.format(
            "%1$lld possible matches. Best: %2$@ by %3$@, %4$@",
            candidates.count,
            best.track.title,
            best.track.artist,
            tier(best.tier))
    }
}
