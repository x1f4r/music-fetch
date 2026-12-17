import Foundation
import MusicFetchCore

// User-facing strings for app chrome, results, library and settings (DESIGN.md §7).

extension Copy {
    static let appName = "Music Fetch"
    static var listenTitle: String { AppLocale.string("Listen") }
    static var libraryTitle: String { AppLocale.string("Library") }
    static var listenAction: String { AppLocale.string("Listen") }
    static var listenHint: String { AppLocale.string("Identifies what's playing") }
    static var backToListen: String { AppLocale.string("Back to Listen") }
    static var listenMethods: String { AppLocale.string("Other Ways to Identify") }
    static var noSelection: String { AppLocale.string("No Selection") }
    static var showAll: String { AppLocale.string("Show All") }
    static var showInLibrary: String { AppLocale.string("Show in Library") }

    /// The toolbar Listen button's help: what its main part does.
    static func listenHelp(_ source: ListenSource) -> String {
        switch source {
        case .microphone: AppLocale.string("Listen with the microphone")
        case .thisMac: AppLocale.string("Listen to audio playing on this Mac")
        case .hum: AppLocale.string("Hum, whistle or sing a tune")
        }
    }
    static var listenMenu: String { AppLocale.string("Listen") }
    static var sessionMenu: String { AppLocale.string("Session") }
    static var humming: String { AppLocale.string("Humming") }
    static var idleValue: String { AppLocale.string("Idle") }
    static var pasteLink: String { AppLocale.string("Paste a link") }
    static var inspector: String { AppLocale.string("Inspector") }
    static var showInspector: String { AppLocale.string("Show Inspector") }
    static var hideInspector: String { AppLocale.string("Hide Inspector") }
    static var pinnedSection: String { AppLocale.string("Pinned") }
    static var search: String { AppLocale.string("Search") }
    static var filter: String { AppLocale.string("Filter") }
    nonisolated static var untitled: String { AppLocale.string("Untitled") }

    /// Title for sessions without one (a live session that found nothing).
    nonisolated static func fallbackTitle(_ kind: SessionKind) -> String {
        switch kind {
        case .listen: microphone
        case .systemAudio: thisMac
        case .hum: hum
        case .lyrics: typeLyric
        case .link, .file: untitled
        }
    }
    static var engineUnavailable: String { AppLocale.string("Music Fetch couldn't open its library.") }
    static var ok: String { AppLocale.string("OK") }
    static var done: String { AppLocale.string("Done") }
    static var cancel: String { AppLocale.string("Cancel") }
    static var open: String { AppLocale.string("Open") }
    static var source: String { AppLocale.string("Source") }

    // MARK: Menus

    static var identifyLinkMenu: String { AppLocale.string("Identify Link…") }
    static var openFileMenu: String { AppLocale.string("Open File…") }
    static var exportEllipsis: String { AppLocale.string("Export…") }
    static var cut: String { AppLocale.string("Cut") }
    static var paste: String { AppLocale.string("Paste") }
    static var selectAll: String { AppLocale.string("Select All") }
    static var searchLibrary: String { AppLocale.string("Search Library") }
    static var searchLyricsMenu: String { AppLocale.string("Type a Lyric…") }
    static var zoomIn: String { AppLocale.string("Zoom In") }
    static var zoomOut: String { AppLocale.string("Zoom Out") }
    static var actualSize: String { AppLocale.string("Actual Size") }
    static var openInMenu: String { AppLocale.string("Open in") }
    static var openMusicFetch: String { AppLocale.string("Open Music Fetch") }
    static var settingsTitle: String { AppLocale.string("Settings") }
    static var serviceNoLink: String { AppLocale.string("There's no link or file to identify.") }

    // MARK: Action row

    static func title(for action: ListenModel.Action) -> String {
        switch action {
        case .tryAgain: tryAgain
        case .humIt: humIt
        case .typeLyric: typeLyric
        case .useMicrophone: useMicrophone
        case .continueSystemAudio: continueAction
        case .openMicrophoneSettings: openSystemSettings
        case .stop: stop
        case .dismiss: ok
        case .allowSpeech: continueAction
        case .skipSpeech: notNow
        }
    }

    static var tryAgainTitle: String { AppLocale.string("Try Again") }

    // MARK: Prompts

    static var microphonePromptTitle: String { AppLocale.string("Allow the microphone?") }
    static var microphonePromptMessage: String {
        AppLocale.string("Music Fetch listens through the microphone to identify the song that's playing or the tune you hum. macOS asks next.")
    }
    static var melodyPromptTitle: String { AppLocale.string("Download the melody library?") }
    static var melodyDownload: String { AppLocale.string("Download") }
    static var notNow: String { AppLocale.string("Not Now") }

    static func melodyPromptMessage(_ bytes: UInt64?) -> String {
        let size = Format.bytes(bytes ?? 48_000_000)
        return AppLocale.format("Humming needs a %@ library that stays on this Mac.", size)
    }

    // MARK: Results

    static var share: String { AppLocale.string("Share") }
    static var copy: String { AppLocale.string("Copy") }
    static var copied: String { AppLocale.string("Copied") }
    static var playPreview: String { AppLocale.string("Play Preview") }
    static var pausePreview: String { AppLocale.string("Pause Preview") }
    static var lyrics: String { AppLocale.string("Lyrics") }
    static var album: String { AppLocale.string("Album") }
    static var released: String { AppLocale.string("Released") }
    static var length: String { AppLocale.string("Length") }
    static var isrc: String { AppLocale.string("ISRC") }
    static var heard: String { AppLocale.string("Heard") }
    static var when: String { AppLocale.string("When") }
    static var matchedByLabel: String { AppLocale.string("Matched by") }
    static var whereLabel: String { AppLocale.string("Where") }
    static var unknownTrack: String { AppLocale.string("ID") }

    /// "Heard › Source": Microphone, This Mac, the site of a link, or a file.
    @MainActor static func sourceName(_ model: SessionModel) -> String {
        switch model.kind {
        case .listen: return microphone
        case .systemAudio: return thisMac
        case .hum: return model.origin == .thisMac ? thisMac : microphone
        case .link:
            return model.source?.site ?? Format.host(model.source?.url ?? model.entry?.sourceUrl) ?? AppLocale.string("Link")
        case .file: return AppLocale.string("File")
        case .lyrics: return AppLocale.string("Typed lyrics")
        }
    }

    /// "Heard › Matched by" for a single answer.
    @MainActor static func matchedBy(_ model: SessionModel) -> String? {
        if let confirmed = model.confirmedTrack {
            if let candidate = model.candidates.first(where: { $0.track.identityKey == confirmed.identityKey }),
                !candidate.sources.isEmpty
            {
                return matchedBy(candidate.sources)
            }
            return AppLocale.string("You")
        }
        let evidence = model.resultSegment?.evidence
        guard let best = evidence?.max(by: { $0.score < $1.score }) else { return nil }
        let live = model.kind == .listen || model.kind == .systemAudio
        let seconds = best.source == .shazam && live ? Int((Double(best.atMs) / 1000).rounded()) : nil
        return matchedBy(best.source, afterSeconds: seconds)
    }

    // MARK: Candidates

    static var humAgain: String { AppLocale.string("Hum again") }
    /// Above the live answers while humming.
    static var soundsLike: String { AppLocale.string("Sounds like") }
    static var liveAnswerHint: String { AppLocale.string("Stops listening and shows the matches") }
    /// The candidates screen when every answer is a long shot.
    static var notSureHum: String { AppLocale.string("Not sure. Try humming the chorus.") }
    static var notSureLyrics: String { AppLocale.string("Not sure. Try different words.") }

    static func liveAnswerAccessibility(_ candidate: Candidate) -> String {
        AppLocale.format("%1$@ by %2$@, %3$@", candidate.track.title, candidate.track.artist, tier(candidate.tier))
    }

    /// Announced once, when the final candidates replace the stage.
    static func candidatesAnnouncement(_ candidates: [Candidate], kind: SessionKind) -> String {
        guard CandidateConfidence(candidates) == .unsure, !candidates.isEmpty else { return possibleMatches(candidates) }
        return kind == .lyrics ? notSureLyrics : notSureHum
    }
    static var thisIsIt: String { AppLocale.string("This is it") }
    static var notHere: String { AppLocale.string("Not here?") }
    static var legendYou: String { AppLocale.string("You") }
    static var yourPitch: String { AppLocale.string("Your pitch") }

    /// "Where" in the song a candidate matched, when a source says so. Melody details
    /// describe the transposition and tempo of the match, not a place, and are skipped.
    static func wherePhrase(_ sources: [CandidateSource]) -> String? {
        sources.lazy
            .filter { $0.kind != .melody && $0.kind != .lyrics }
            .compactMap(\.detail)
            .first { !$0.isEmpty }
    }

    static func yourHum(_ seconds: Int) -> String {
        AppLocale.format("Your hum · %lld s", seconds)
    }

    static func overlayTitle(_ title: String) -> String {
        AppLocale.format("Your hum vs. %@", title)
    }

    static func secondsHummed(_ seconds: Int) -> String {
        AppLocale.format("%lld seconds hummed", seconds)
    }

    /// VoiceOver summary of the overlay: how much of the hum follows the song.
    static func overlayAccessibility(title: String, alignment: MelodyAlignment) -> String {
        var voiced = 0
        var close = 0
        for (query, reference) in zip(alignment.query, alignment.reference) where query.isFinite {
            voiced += 1
            if reference.isFinite, abs(query - reference) <= 1.5 { close += 1 }
        }
        let percent = voiced > 0 ? Int((Double(close) / Double(voiced) * 100).rounded()) : 0
        return AppLocale.format("Your hum compared with %1$@: %2$lld percent of it follows the song", title, percent)
    }

    static func candidateAccessibility(_ candidate: Candidate, rank: Int) -> String {
        AppLocale.format("%1$lld. %2$@ by %3$@, %4$@", rank, candidate.track.title, candidate.track.artist, tier(candidate.tier))
    }

    static var lyricPrompt: String { AppLocale.string("Type a lyric you remember") }
    static var lyricsEmpty: String { AppLocale.string("No songs with that lyric.") }
    static var tryDifferentWords: String { AppLocale.string("Try different words") }
    static var choose: String { AppLocale.string("Choose") }

    // MARK: Mix

    static var confirm: String { AppLocale.string("Confirm") }
    static var notThis: String { AppLocale.string("Not this") }
    static var notThisMenu: String { AppLocale.string("Not This") }
    static var humPart: String { AppLocale.string("Hum This Part") }
    static var match: String { AppLocale.string("Match") }
    static var evidenceLabel: String { AppLocale.string("Evidence") }
    static var timeline: String { AppLocale.string("Timeline") }
    static var timeAxis: String { AppLocale.string("Time") }
    static var tracksSeries: String { AppLocale.string("Tracks") }
    static var analyzing: String { AppLocale.string("Analyzing") }
    static var stoppedPlain: String { AppLocale.string("Stopped") }
    static var didNotFinish: String { AppLocale.string("Didn't finish") }
    static var waitingForConnection: String { AppLocale.string("Waiting for connection") }

    static func useAlternate(_ track: Track) -> String {
        AppLocale.format("Use “%1$@” by %2$@", track.title, track.artist)
    }

    static func playOnSite(_ site: String, cue: String) -> String {
        AppLocale.format("Play on %1$@ at %2$@", site, cue)
    }

    static func trackCount(_ count: Int) -> String {
        AppLocale.format("%lld tracks", count)
    }

    static func identifiedProgress(_ count: Int) -> String {
        AppLocale.format("%lld identified", count)
    }

    static func segmentAccessibility(_ segment: Segment, showsIndex: Bool) -> String {
        let position = showsIndex ? "\(segment.itemIndex + 1)" : Format.cue(milliseconds: segment.startMs)
        guard let track = segment.track else { return "\(position), \(unknownTrack)" }
        return AppLocale.format("%1$@, %2$@ by %3$@, %4$@", position, track.title, track.artist, tier(segment.tier))
    }

    // MARK: Export

    static var exportMenu: String { AppLocale.string("Export") }
    static var copyTracklist: String { AppLocale.string("Copy Tracklist") }
    static var exportFailed: String { AppLocale.string("Couldn't save the file.") }
    static var formatLabel: String { AppLocale.string("Format:") }

    static func exportTitle(_ format: ExportFormat) -> String {
        switch format {
        case .text: AppLocale.string("Export as Text…")
        case .csv: AppLocale.string("Export as CSV…")
        case .cue: AppLocale.string("Export as CUE…")
        case .json: AppLocale.string("Export as JSON…")
        }
    }

    static func formatName(_ format: ExportFormat) -> String {
        switch format {
        case .text: AppLocale.string("Text")
        case .csv: "CSV"
        case .cue: "CUE"
        case .json: "JSON"
        }
    }

    // MARK: Settings › Audio

    static var settingsAudio: String { AppLocale.string("Audio") }
    static var microphoneOrder: String { AppLocale.string("Microphone order") }
    static var microphoneOrderFooter: String { AppLocale.string("Music Fetch listens with the first connected microphone. Drag to reorder.") }
    static var listenTo: String { AppLocale.string("Listen to") }
    static var systemOutput: String { AppLocale.string("System output") }
    static var notConnected: String { AppLocale.string("Not connected") }
    static var outputFooter: String { AppLocale.string("When the chosen output isn't connected, the system output is used.") }
    static var inUse: String { AppLocale.string("In use") }

    static func moveUp(_ device: String) -> String {
        AppLocale.format("Move %@ up", device)
    }

    static func moveDown(_ device: String) -> String {
        AppLocale.format("Move %@ down", device)
    }

    static func forget(_ device: String) -> String {
        AppLocale.format("Forget %@", device)
    }

    // MARK: Library

    static var filterAll: String { AppLocale.string("All") }
    static var filterHeard: String { AppLocale.string("Heard") }
    static var filterHummed: String { AppLocale.string("Hummed") }
    static var filterLinks: String { AppLocale.string("Links") }
    static var filterMixes: String { AppLocale.string("Mixes") }
    static var filterPinned: String { AppLocale.string("Pinned") }
    static var libraryEmptyTitle: String { AppLocale.string("Nothing identified yet") }
    static var libraryEmptyMessage: String { AppLocale.string("Songs you identify will show up here.") }
    static var libraryEmptyFiltered: String { AppLocale.string("Nothing here yet") }
    static var noPinnedTitle: String { AppLocale.string("Nothing pinned yet") }
    static var noPinnedMessage: String { AppLocale.string("Pin songs and mixes to keep them here and in the sidebar.") }
    static var pin: String { AppLocale.string("Pin") }
    static var unpin: String { AppLocale.string("Unpin") }
    static var pinned: String { AppLocale.string("Pinned") }
    static var delete: String { AppLocale.string("Delete") }
    static var deleteConfirmMessage: String { AppLocale.string("The tracklist and its saved audio will be removed.") }

    static func deleteConfirmTitle(_ title: String) -> String {
        AppLocale.format("Delete “%@”?", title)
    }

    static func sessionsCount(_ count: Int) -> String {
        AppLocale.format("%lld sessions", count)
    }

    static func candidatesCount(_ artist: String, _ count: Int) -> String {
        artist.isEmpty
            ? AppLocale.format("%lld candidates", count)
            : AppLocale.format("%1$@ · %2$lld candidates", artist, count)
    }

    static func recentAccessibility(_ entry: LibraryEntry) -> String {
        let title = entry.track?.title ?? entry.title
        let artist = entry.track?.artist ?? entry.subtitle ?? ""
        return artist.isEmpty ? title : AppLocale.format("%1$@ by %2$@", title, artist)
    }

    // MARK: Announcements and notifications

    static func noMatchAnnouncement(_ reason: NoMatchReason) -> String {
        reason == .notFound ? noMatch(.notFound) : AppLocale.format("No match found. %@", noMatch(reason))
    }

    static func notificationTitle(_ track: Track) -> String {
        track.artist.isEmpty ? track.title : "\(track.title) — \(track.artist)"
    }

    // MARK: Providers

    static var providerPanelTitle: String { AppLocale.string("Where do you listen?") }
    static var providerPanelMessage: String { AppLocale.string("Songs you identify open there. You can change this in Settings.") }
    static var moreProviders: String { AppLocale.string("More…") }
    static var skip: String { AppLocale.string("Skip") }
    static var providerService: String { AppLocale.string("Service") }
    static var customProviderEllipsis: String { AppLocale.string("Custom…") }
    static var providerName: String { AppLocale.string("Name") }
    static var providerNamePrompt: String { AppLocale.string("Name of the app or site") }
    static var providerAddress: String { AppLocale.string("Web address") }
    static let providerAddressPrompt = "https://example.com/search?q={query}"
    static var providerAddressHelp: String { AppLocale.string("{query} becomes the artist and title. {artist}, {title} and {isrc} work too.") }
    static var providerAddressInvalid: String { AppLocale.string("Enter a web address with {query}, {artist}, {title} or {isrc} in it.") }

    // MARK: Settings

    static var settingsGeneral: String { AppLocale.string("General") }
    static var settingsServices: String { AppLocale.string("Services") }
    static var settingsMelody: String { AppLocale.string("Melody") }
    static var settingsStorage: String { AppLocale.string("Storage") }
    static var settingsAbout: String { AppLocale.string("About") }
    static var openSongsIn: String { AppLocale.string("Open songs in") }
    static var language: String { AppLocale.string("Language") }
    nonisolated static var languageSystem: String { AppLocale.string("Follow system") }
    static var showInMenuBar: String { AppLocale.string("Show in menu bar") }
    static var launchAtLogin: String { AppLocale.string("Launch at login") }
    static var notifyInBackground: String { AppLocale.string("Notify when a result arrives in the background") }
    static let audd = "AudD"
    static var apiToken: String { AppLocale.string("API token") }
    static var auddFooter: String { AppLocale.string("Optional. Tried when the free match fails.") }
    static let acrCloud = "ACRCloud"
    static var acrHumming: String { AppLocale.string("ACRCloud humming") }
    static var host: String { AppLocale.string("Host") }
    static var accessKey: String { AppLocale.string("Access key") }
    static var accessSecret: String { AppLocale.string("Access secret") }
    static var acrFooter: String { AppLocale.string("Optional. Used for recordings.") }
    static var acrHummingFooter: String { AppLocale.string("Optional. A second opinion when you hum.") }
    static var melodyLibrary: String { AppLocale.string("Melody library") }
    /// The index's learned encoder file.
    static var melodyModel: String { AppLocale.string("Melody model") }
    static var melodyModelNote: String { AppLocale.string("Helps recognize more hums.") }
    static var downloadMelodyModel: String { AppLocale.string("Download the melody model") }
    static var updateMelodyModel: String { AppLocale.string("Update the melody model") }
    static var installed: String { AppLocale.string("Installed") }
    static var updated: String { AppLocale.string("Updated") }
    static var checkForUpdates: String { AppLocale.string("Check for Updates") }
    static var remove: String { AppLocale.string("Remove") }
    static var update: String { AppLocale.string("Update") }
    static var melodyError: String { AppLocale.string("Couldn't download. Check your connection.") }
    static var melodyFooter: String { AppLocale.string("Needed to recognize humming, whistling and singing. Stays on this Mac.") }
    static var whileHumming: String { AppLocale.string("While humming") }
    static var alsoSearchLyrics: String { AppLocale.string("Also search lyrics you sing") }
    static var autoStopAfterPause: String { AppLocale.string("Stop automatically") }

    /// Under "Also search lyrics you sing": where words are recognized, or why they can't be.
    static func speechNote(_ status: SpeechAccess.Status?, language: String) -> String {
        switch status {
        case .denied:
            return AppLocale.string("Speech recognition is off for Music Fetch in System Settings.")
        case .unsupported:
            let name = AppLocale.locale.localizedString(forIdentifier: language) ?? language
            return AppLocale.format("This Mac can't recognize %@ speech on its own.", name)
        default:
            return AppLocale.string("Words are recognized on this Mac.")
        }
    }
    static var autoStopFooter: String { AppLocale.string("After a pause, or as soon as the song is clear.") }
    static var onDisk: String { AppLocale.string("On disk") }
    static var cachedAudio: String { AppLocale.string("Cached audio") }
    static var clearCache: String { AppLocale.string("Clear Cache") }
    static var location: String { AppLocale.string("Location") }
    static var showInFinder: String { AppLocale.string("Show in Finder") }
    static var licenses: String { AppLocale.string("Licenses") }
    static var acknowledgements: String { AppLocale.string("Acknowledgements") }
    static var aboutLine: String { AppLocale.string("Identifies songs from what you hear, hum or link.") }

    static func melodyInstalled(songs: UInt32, bytes: UInt64) -> String {
        AppLocale.format("%1$@ songs · %2$@", Format.number(songs), Format.bytes(bytes))
    }

    static func melodyNotInstalled(_ bytes: UInt64?) -> String {
        guard let bytes else { return AppLocale.string("Not installed") }
        return AppLocale.format("Not installed · %@", Format.bytes(bytes))
    }

    static func updateAvailable(_ bytes: UInt64?) -> String {
        guard let bytes else { return AppLocale.string("Update available") }
        return AppLocale.format("Update available · %@", Format.bytes(bytes))
    }

    static func downloadProgress(fraction: Double, total: UInt64?) -> String {
        guard let total else { return fraction.formatted(.percent.precision(.fractionLength(0)).locale(AppLocale.locale)) }
        let done = UInt64(Double(total) * min(max(fraction, 0), 1))
        return AppLocale.format("%1$@ of %2$@", Format.bytes(done), Format.bytes(total))
    }

    static func clearCacheConfirm(_ size: String) -> String {
        AppLocale.format("Clear %@ of cached audio? Pinned sessions keep their audio.", size)
    }

    static func versionLine(version: String, build: String) -> String {
        AppLocale.format("Music Fetch %1$@ (%2$@)", version, build)
    }
}

extension LibraryEntry {
    /// The track title, the stored title, or a title from the session kind.
    nonisolated var displayTitle: String {
        if let title = track?.title, !title.isEmpty { return title }
        if !title.isEmpty { return title }
        return Copy.fallbackTitle(kind)
    }
}
