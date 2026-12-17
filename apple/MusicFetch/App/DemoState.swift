import AppKit
import Foundation
import MusicFetchCore
import Observation
import QuartzCore

/// Deterministic app states for screenshots: launch with `-MFDemoState <state>`.
/// The app then runs on `FakeEngine` and never touches the real library, and nothing
/// it changes is written to the app's preferences.
///
/// States: idle, listening, hum, hum-answers, matching, result, candidates, candidates-unsure, mix, collection, library,
/// library-selection, library-pinned, session, noMatch, captureSilent, downloading,
/// prePrompt, speechPrePrompt, micDenied, melodyPrompt, lyrics, failed, providers, providers-custom,
/// settings-general, settings-general-custom, settings-services, settings-melody, settings-melody-model,
/// settings-melody-speech-off,
/// settings-melody-downloading, settings-storage, settings-about.
///
/// Options for the screenshot tests (apple/MusicFetchUITests):
/// - `-MFWindowSize 1180x760`: the main window's content size.
/// - `-MFAppearance light|dark`: the app's appearance, whatever the system uses.
/// - `-MFReduceMotion YES`: crossfades instead of springs, so states settle quickly.
/// - `-MFInspector YES|NO`: whether the inspector starts open (default open).
nonisolated struct DemoState: Sendable {
    let name: String
    var windowSize: CGSize?
    var appearance: String?
    var reduceMotion = false
    var fast = false
    var inspector: Bool?
    var language: AppLanguage?
    /// Laid out in a window that is never shown (`-MFRender`): no activation, no
    /// window moves, no Settings window.
    var offscreen = false

    init(name: String) {
        self.name = name
    }

    static func fromLaunchArguments(_ defaults: UserDefaults = .standard) -> DemoState? {
        // Unit tests host the app: keep them away from the real library. (Tests that drive
        // live sessions themselves create `DemoState(name: "tests-manual")`.)
        if ProcessInfo.processInfo.environment["XCTestConfigurationFilePath"] != nil { return DemoState(name: "tests") }
        // The offscreen harness builds its own states; the app's model stays on the fake engine.
        if RenderHarness.isActive {
            var state = DemoState(name: "render")
            state.offscreen = true
            return state
        }
        #if DEBUG
        if DemoSessionHost.isActive {
            var state = DemoState(name: "idle")
            state.reduceMotion = true
            state.fast = true
            return state
        }
        #endif
        guard let name = defaults.string(forKey: "MFDemoState"), !name.isEmpty else { return nil }
        var state = DemoState(name: name)
        state.windowSize = defaults.string(forKey: "MFWindowSize").flatMap(Self.size)
        state.appearance = defaults.string(forKey: "MFAppearance")?.lowercased()
        state.reduceMotion = defaults.bool(forKey: "MFReduceMotion")
        state.fast = defaults.bool(forKey: "MFDemoFast")
        state.inspector = defaults.object(forKey: "MFInspector") != nil ? defaults.bool(forKey: "MFInspector") : nil
        state.language = defaults.string(forKey: "MFLanguage").flatMap(AppLanguage.init(rawValue:))
        return state
    }

    /// Unit tests host the app (`tests`, `tests-manual`): no windows, no settling.
    var isTest: Bool { name.hasPrefix("tests") }

    /// "1180x760".
    static func size(_ text: String) -> CGSize? {
        let parts = text.lowercased().split(separator: "x").compactMap { Double($0) }
        guard parts.count == 2, parts[0] > 0, parts[1] > 0 else { return nil }
        return CGSize(width: parts[0], height: parts[1])
    }

    var scenario: FakeEngine.Scenario {
        switch name {
        case "listening": .listening
        case "hum": .hum
        case "hum-answers": .humAnswers
        case "matching": .matching
        case "noMatch": .noMatch
        case "captureSilent": .captureSilent
        case "downloading": .downloading
        case "mix": .mix
        case "tests-manual": .manual
        default: .interactive
        }
    }

    /// The settings pane to open, for `settings-<pane>`.
    var settingsPane: String? {
        guard name.hasPrefix("settings-") else { return nil }
        return name.dropFirst("settings-".count).split(separator: "-").first.map(String.init)
    }

    /// `-MFAppearance`, before any window appears.
    @MainActor
    func applyAppearance() {
        switch appearance {
        case "dark": NSApp.appearance = NSAppearance(named: .darkAqua)
        case "light": NSApp.appearance = NSAppearance(named: .aqua)
        default: break
        }
    }

    @MainActor
    func apply(to app: AppModel) async {
        // Screenshots show the window in front, active when the system allows it.
        if !isTest, !offscreen {
            applyAppearance()
            NSApp.activate()
            NSApp.windows.filter(\.isVisible).forEach { $0.orderFrontRegardless() }
        }
        let mainWindow = offscreen ? nil : Self.mainWindow()
        if let windowSize, let window = mainWindow {
            window.appearance = NSApp.appearance
            window.setContentSize(windowSize)
            if let screen = window.screen ?? NSScreen.main {
                window.setFrameTopLeftPoint(NSPoint(x: screen.visibleFrame.minX + 16, y: screen.visibleFrame.maxY - 16))
            }
        }
        switch name {
        case "listening", "matching", "noMatch":
            app.listenNow(.microphone)
        case "hum", "hum-answers":
            app.listenNow(.hum)
        case "captureSilent":
            app.listenNow(.thisMac)
        case "result":
            if let model = await app.session(DemoFixtures.resultID) {
                app.route = .listen
                app.listen.shown = model
            }
        case "candidates":
            if let model = await app.session(DemoFixtures.humID) {
                app.route = .listen
                app.listen.shown = model
            }
        case "candidates-unsure":
            if let model = await app.session(DemoFixtures.unsureHumID) {
                app.route = .listen
                app.listen.shown = model
            }
        case "mix", "downloading":
            app.identify("https://www.youtube.com/watch?v=demo")
        case "collection":
            app.identify("https://open.spotify.com/album/demo")
        case "library":
            app.route = .library
        case "library-selection":
            app.route = .library
            app.library.selection = [DemoFixtures.resultID, DemoFixtures.mixID, DemoFixtures.humID]
        case "library-pinned":
            app.route = .library
            app.library.filter = .pinned
        case "session":
            _ = await app.session(DemoFixtures.mixID)
            app.openInLibrary(DemoFixtures.mixID)
        case "prePrompt":
            // The explanation comes with choosing This Mac.
            app.listen.select(.thisMac)
            app.listen.showForDemo(.systemAudioPrePrompt)
        case "micDenied":
            app.listen.showForDemo(.microphoneDenied)
        case "speechPrePrompt":
            // The first hum on macOS 15 explains speech recognition before macOS asks.
            app.listen.start(.hum)
        case "failed":
            app.listen.showForDemo(.failed(.mediaUnavailable, nil))
        case "melodyPrompt":
            app.showMelodyPrompt = true
        case "providers":
            app.presentProviderPanel()
        case "providers-custom":
            app.presentProviderPanel(startingWithCustom: true)
        case "settings-general-custom":
            app.setPreferredProvider(.custom, custom: CustomProvider(name: "Radio Archive", template: "https://radio.example.org/find?q="))
        case "lyrics":
            app.presentLyricSearch()
            app.lyricSearch?.text = "a few words I half remember"
            app.lyricSearch?.search()
        default:
            break
        }
        var targetWindow = mainWindow
        if let pane = settingsPane, !offscreen {
            // In memory only: the Settings window reads it instead of the stored pane.
            app.demoSettingsPane = pane
            await Self.waitUntil(timeout: .seconds(5)) { app.openSettingsAction != nil }
            NSApp.activate()
            app.openSettingsAction?()
            await Self.waitUntil(timeout: .seconds(5)) { Self.settingsWindow(excluding: mainWindow) != nil }
            if let settingsWin = Self.settingsWindow(excluding: mainWindow) {
                settingsWin.appearance = NSApp.appearance
                settingsWin.orderFrontRegardless()
                targetWindow = settingsWin
            }
            if name == "settings-melody-model" {
                (app.engine as? FakeEngine)?.setMelodyStatus(DemoFixtures.melodyStatusWithoutEncoder)
                app.settings.refreshMelody()
                await Self.waitUntil(timeout: .seconds(5)) {
                    if case .available = app.settings.encoder { return true }
                    return false
                }
            }
            if name == "settings-melody-downloading" {
                app.settings.downloadMelody()
                await Self.waitUntil(timeout: .seconds(5)) {
                    if case .downloading = app.settings.melodyState { return true }
                    return false
                }
            }
            if name == "settings-storage" {
                await Self.waitUntil(timeout: .seconds(5)) { app.settings.storage != nil }
            }
        }
        if !isTest {
            await waitForStateCondition(app, mainWindow: mainWindow)
            if !offscreen, let targetWindow {
                await Self.settleWindow(targetWindow, expectedSize: targetWindow === mainWindow ? windowSize : nil)
            }
            app.demoReady = true
        }
    }

    @MainActor
    private func waitForStateCondition(_ app: AppModel, mainWindow: NSWindow?) async {
        switch name {
        case "listening":
            await Self.waitUntil { app.listen.stage == .listening && app.listen.signal.level > 0 }
        case "hum":
            await Self.waitUntil { app.listen.stage == .listening && app.listen.voicedSeconds >= 2 }
        case "hum-answers":
            await Self.waitUntil { app.listen.stage == .listening && !app.listen.liveAnswers.isEmpty && app.listen.voicedSeconds >= 4 }
        case "matching":
            await Self.waitUntil { app.listen.stage == .matching }
        case "noMatch":
            await Self.waitUntil { app.listen.stage == .noMatch(.notFound) }
        case "captureSilent":
            await Self.waitUntil { app.listen.stage == .listening && app.listen.notice == .captureSilent }
        case "mix":
            await Self.waitUntil { (app.listen.shown?.segments.count ?? 0) >= DemoFixtures.mixSegments.count }
        case "downloading":
            await Self.waitUntil {
                app.listen.stage == .link && app.listen.linkRevealed && app.listen.linkSession?.phase == .downloading
            }
        case "collection":
            await Self.waitUntil {
                app.listen.shown?.presentation == .collection && app.listen.shown?.isRunning == false
                    && (app.listen.shown?.listedSegments.count ?? 0) >= DemoFixtures.collectionSegments.count
            }
        case "lyrics":
            await Self.waitUntil {
                app.lyricSearch?.isSearching == false && !(app.lyricSearch?.results.isEmpty ?? true)
                    && (offscreen || mainWindow?.attachedSheet != nil)
            }
        case "providers", "providers-custom", "melodyPrompt":
            if !offscreen, let mainWindow {
                await Self.waitUntil { mainWindow.attachedSheet != nil }
            }
        case "result":
            await Self.waitUntil { app.listen.shown?.id == DemoFixtures.resultID }
        case "candidates":
            await Self.waitUntil { app.listen.shown?.id == DemoFixtures.humID }
        case "candidates-unsure":
            await Self.waitUntil { app.listen.shown?.id == DemoFixtures.unsureHumID }
        case "session":
            await Self.waitUntil { app.cachedSession(DemoFixtures.mixID) != nil }
        default:
            break
        }
    }

    @MainActor
    static func mainWindow() -> NSWindow? {
        if let byID = NSApp.windows.first(where: { $0.identifier?.rawValue.hasPrefix("main") == true }) {
            return byID
        }
        return NSApp.windows.first(where: {
            $0.isVisible && $0.styleMask.contains(.titled) && $0.level == .normal
                && ($0.identifier?.rawValue.localizedCaseInsensitiveContains("settings") != true)
        })
    }

    @MainActor
    static func settingsWindow(excluding main: NSWindow?) -> NSWindow? {
        if let byID = NSApp.windows.first(where: {
            $0 !== main && $0.isVisible && ($0.identifier?.rawValue.localizedCaseInsensitiveContains("settings") == true)
        }) {
            return byID
        }
        return NSApp.windows.first(where: {
            $0 !== main && $0.isVisible && $0.styleMask.contains(.titled) && $0.level == .normal
        })
    }

    @MainActor
    static func waitUntil(timeout: Duration = .seconds(15), _ condition: () -> Bool) async {
        let deadline = ContinuousClock.now + timeout
        while !condition(), ContinuousClock.now < deadline {
            try? await Task.sleep(for: .milliseconds(10))
        }
    }

    /// Waits until layout, toolbar geometry, sheet frames and finite CoreAnimation transitions
    /// have stopped changing across consecutive display ticks.
    @MainActor
    static func settleWindow(_ window: NSWindow, expectedSize: CGSize?) async {
        var lastSignature = ""
        var stableFrames = 0
        for _ in 0..<80 {
            window.layoutIfNeeded()
            if let sheet = window.attachedSheet { sheet.layoutIfNeeded() }
            CATransaction.flush()
            NSApp.updateWindows()

            let sizeOK: Bool
            if let expectedSize {
                let content = window.contentRect(forFrameRect: window.frame).size
                sizeOK = abs(content.width - expectedSize.width) <= 2 && abs(content.height - expectedSize.height) <= 2
            } else {
                sizeOK = window.frame.width > 100 && window.frame.height > 100
            }

            let animating = hasFiniteAnimations(in: window.contentView?.superview?.layer)
                || hasFiniteAnimations(in: window.attachedSheet?.contentView?.superview?.layer)

            var sig = "\(Int(window.frame.width))x\(Int(window.frame.height))"
            if let sheet = window.attachedSheet {
                sig += "|S:\(Int(sheet.frame.minX)),\(Int(sheet.frame.minY)),\(Int(sheet.frame.width))x\(Int(sheet.frame.height))"
            }
            #if DEBUG
            sig += "|T:" + ToolbarGeometry(window: window).signature
            #endif

            if sizeOK && !animating && sig == lastSignature {
                stableFrames += 1
                if stableFrames >= 2 { return }
            } else {
                stableFrames = 0
                lastSignature = sig
            }
            try? await Task.sleep(for: .milliseconds(16))
        }
    }

    @MainActor
    private static func hasFiniteAnimations(in layer: CALayer?) -> Bool {
        guard let layer else { return false }
        if let keys = layer.animationKeys() {
            for key in keys {
                if let animation = layer.animation(forKey: key),
                    !animation.repeatCount.isInfinite, animation.repeatCount <= 10, animation.duration < 10
                {
                    return true
                }
            }
        }
        if let sublayers = layer.sublayers {
            for sub in sublayers where hasFiniteAnimations(in: sub) {
                return true
            }
        }
        return false
    }
}

#if DEBUG
/// Single-process demo controller used by `ScreenshotTests` (`-MFDemoSession <dir>`).
/// Only compiled in Debug builds and inactive for normal users.
@MainActor
@Observable
final class DemoSessionHost {
    struct Request: Decodable, Sendable {
        var seq: Int
        var state: String
        var width: Int
        var height: Int
        var dark: Bool
        var inspector: Bool
    }

    struct Ready: Encodable, Sendable {
        var seq: Int
        var isSettings: Bool
        var timedOut: Bool
    }

    nonisolated static let requestNotification = Notification.Name("local.musicfetch.demo.request")

    nonisolated static let directory: URL? = {
        UserDefaults.standard.string(forKey: "MFDemoSession").map { URL(fileURLWithPath: $0) }
    }()

    nonisolated static var isActive: Bool { directory != nil }

    static var shared: DemoSessionHost?

    var app: AppModel
    var generation = 0

    @ObservationIgnored private let dir: URL
    @ObservationIgnored private var nextSeq = 1
    @ObservationIgnored private var processing = false
    @ObservationIgnored private var dirFD: Int32 = -1
    @ObservationIgnored private var watcher: DispatchSourceFileSystemObject?
    @ObservationIgnored private var observer: NSObjectProtocol?

    static func createIfActive() -> DemoSessionHost? {
        guard let dir = directory else { return nil }
        let host = DemoSessionHost(dir: dir)
        shared = host
        return host
    }

    private init(dir: URL) {
        self.dir = dir
        var initial = DemoState(name: "idle")
        initial.reduceMotion = true
        initial.fast = true
        self.app = AppModel(demo: initial)
    }

    func start() {
        observer = DistributedNotificationCenter.default().addObserver(
            forName: Self.requestNotification, object: dir.path, queue: .main
        ) { [weak self] _ in
            MainActor.assumeIsolated { self?.checkForRequest() }
        }
        let fd = open(dir.path, O_EVTONLY)
        if fd >= 0 {
            dirFD = fd
            let source = DispatchSource.makeFileSystemObjectSource(fileDescriptor: fd, eventMask: .write, queue: .main)
            source.setEventHandler { [weak self] in
                MainActor.assumeIsolated { self?.checkForRequest() }
            }
            source.setCancelHandler { close(fd) }
            source.resume()
            watcher = source
        }
        Task { @MainActor [weak self] in
            guard let self else { return }
            await DemoState.waitUntil(timeout: .seconds(10)) { DemoState.mainWindow() != nil }
            try? Data("ok\n".utf8).write(to: self.dir.appending(path: "booted"), options: .atomic)
            self.checkForRequest()
            // Fallback poll in case DNC or vnode notifications are coalesced on the runner.
            while !Task.isCancelled {
                try? await Task.sleep(for: .milliseconds(50))
                self.checkForRequest()
            }
        }
    }

    private func checkForRequest() {
        guard !processing else { return }
        let file = dir.appending(path: "request-\(nextSeq).json")
        guard let data = try? Data(contentsOf: file),
            let request = try? JSONDecoder().decode(Request.self, from: data)
        else { return }
        processing = true
        Task { @MainActor [weak self] in
            guard let self else { return }
            await self.handle(request)
            self.nextSeq += 1
            self.processing = false
            self.checkForRequest()
        }
    }

    private func handle(_ request: Request) async {
        // 1. Cleanly tear down the previous state's sheets, alerts, running sessions and Settings window.
        let previous = app
        previous.prepareForTermination()
        previous.lyricSearch?.cancel()
        previous.showProviderPanel = false
        previous.showMelodyPrompt = false
        previous.microphonePrePromptSource = nil
        previous.deleteConfirmation = nil
        previous.exportError = nil

        let mainWindow = DemoState.mainWindow()
        for window in NSApp.windows where window !== mainWindow && window.styleMask.contains(.titled) && window.level == .normal {
            window.orderOut(nil)
            window.close()
        }
        if let mainWindow {
            await DemoState.waitUntil(timeout: .milliseconds(600)) {
                mainWindow.attachedSheet == nil && mainWindow.sheets.isEmpty
                    && DemoState.settingsWindow(excluding: mainWindow) == nil
            }
            if let sheet = mainWindow.attachedSheet {
                mainWindow.endSheet(sheet)
                await DemoState.waitUntil(timeout: .seconds(2)) {
                    mainWindow.attachedSheet == nil && mainWindow.sheets.isEmpty
                }
            }
        }

        // 2. Apply appearance & window frame before mounting the fresh SwiftUI root.
        let targetAppearance = NSAppearance(named: request.dark ? .darkAqua : .aqua)
        NSApp.appearance = targetAppearance
        if let mainWindow {
            mainWindow.appearance = targetAppearance
            mainWindow.setContentSize(NSSize(width: request.width, height: request.height))
            if let screen = mainWindow.screen ?? NSScreen.main {
                mainWindow.setFrameTopLeftPoint(NSPoint(x: screen.visibleFrame.minX + 16, y: screen.visibleFrame.maxY - 16))
            }
            NSApp.activate()
            mainWindow.orderFrontRegardless()
        }

        // 3. Build a brand-new AppModel and remount RootView (.id(generation)) so zero state leaks.
        var demo = DemoState(name: request.state)
        demo.windowSize = CGSize(width: request.width, height: request.height)
        demo.appearance = request.dark ? "dark" : "light"
        demo.reduceMotion = true
        demo.fast = true
        demo.inspector = request.inspector

        let next = AppModel(demo: demo)
        app = next
        generation += 1

        // 4. Wait until RootView's `.task` finishes `next.start()` and sets `demoReady = true`.
        await DemoState.waitUntil(timeout: .seconds(20)) { next.demoReady }
        CATransaction.flush()
        try? await Task.sleep(for: .milliseconds(16))

        let ready = Ready(seq: request.seq, isSettings: demo.settingsPane != nil, timedOut: !next.demoReady)
        if let data = try? JSONEncoder().encode(ready) {
            try? data.write(to: dir.appending(path: "ready-\(request.seq).json"), options: .atomic)
        }
    }
}
#endif
