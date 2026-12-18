import AppKit
#if DEBUG
import Darwin
#endif
import Foundation
import MusicFetchCore
import Observation
import QuartzCore
#if DEBUG
import Synchronization
#endif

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
    #if DEBUG
    var fast = false
    #else
    var fast: Bool { false }
    #endif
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
        #if DEBUG
        state.fast = defaults.bool(forKey: "MFDemoFast")
        #endif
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

    /// Applies non-overlay model state (engine playback, library routes, fixtures).
    @MainActor
    func applyModelState(to app: AppModel) async {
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
        case "settings-general-custom":
            app.setPreferredProvider(.custom, custom: CustomProvider(name: "Radio Archive", template: "https://radio.example.org/find?q="))
        case "settings-melody-model":
            (app.engine as? FakeEngine)?.setMelodyStatus(DemoFixtures.melodyStatusWithoutEncoder)
            app.settings.refreshMelody()
        case "settings-melody-downloading":
            app.settings.downloadMelody()
        default:
            break
        }
        if let pane = settingsPane, !offscreen {
            app.demoSettingsPane = pane
        }
    }

    /// Presents sheets, alerts, or the Settings window after the model is mounted in SwiftUI.
    @MainActor
    func presentOverlayIfNeeded(on app: AppModel, mainWindow: NSWindow?) async -> NSWindow? {
        switch name {
        case "melodyPrompt":
            app.showMelodyPrompt = true
        case "providers":
            app.presentProviderPanel()
        case "providers-custom":
            app.presentProviderPanel(startingWithCustom: true)
        case "lyrics":
            app.presentLyricSearch()
            app.lyricSearch?.text = "a few words I half remember"
            app.lyricSearch?.search()
        default:
            break
        }
        var targetWindow = mainWindow
        if settingsPane != nil, !offscreen {
            await Self.waitUntil(timeout: .seconds(5)) { app.openSettingsAction != nil }
            NSApp.activate()
            app.openSettingsAction?()
            await Self.waitUntil(timeout: .seconds(5)) { Self.settingsWindow(excluding: mainWindow) != nil }
            if let settingsWin = Self.settingsWindow(excluding: mainWindow) {
                settingsWin.appearance = NSApp.appearance
                settingsWin.orderFrontRegardless()
                targetWindow = settingsWin
            }
            CATransaction.flush()
            try? await Task.sleep(for: .milliseconds(20))
            if let settingsWin = Self.settingsWindow(excluding: mainWindow),
                let fit = settingsWin.contentView?.fittingSize,
                fit.width > 100, fit.height > 100,
                settingsWin.contentRect(forFrameRect: settingsWin.frame).height > fit.height + 20
            {
                settingsWin.setContentSize(NSSize(width: settingsWin.contentRect(forFrameRect: settingsWin.frame).width, height: fit.height))
            }
        }
        return targetWindow
    }

    /// Waits for model-level asynchronous state (FakeEngine bursts, storage/melody lookups).
    @MainActor
    func waitForModelCondition(_ app: AppModel) async {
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
        case "result":
            await Self.waitUntil { app.listen.shown?.id == DemoFixtures.resultID }
        case "candidates":
            await Self.waitUntil { app.listen.shown?.id == DemoFixtures.humID }
        case "candidates-unsure":
            await Self.waitUntil { app.listen.shown?.id == DemoFixtures.unsureHumID }
        case "session":
            await Self.waitUntil { app.cachedSession(DemoFixtures.mixID) != nil }
        case "settings-melody-model":
            await Self.waitUntil(timeout: .seconds(5)) {
                if case .available = app.settings.encoder { return true }
                return false
            }
        case "settings-melody-downloading":
            await Self.waitUntil(timeout: .seconds(5)) {
                if case .downloading = app.settings.melodyState { return true }
                return false
            }
        case "settings-storage":
            await Self.waitUntil(timeout: .seconds(5)) { app.settings.storage != nil }
        default:
            break
        }
    }

    /// True once WindowServer has composited `window` on screen at full opacity.
    @MainActor
    static func isWindowCompositedOnScreen(_ window: NSWindow) -> Bool {
        guard window.isVisible, window.alphaValue >= 0.99, window.windowNumber > 0 else { return false }
        let targetID = window.windowNumber
        guard let list = CGWindowListCopyWindowInfo([.optionOnScreenOnly], kCGNullWindowID) as? [[String: Any]] else {
            return true
        }
        for info in list {
            if let num = info[kCGWindowNumber as String] as? Int, num == targetID {
                let onScreen = (info[kCGWindowIsOnscreen as String] as? Bool) ?? true
                let alpha = (info[kCGWindowAlpha as String] as? Double) ?? 1.0
                return onScreen && alpha >= 0.99
            }
        }
        return false
    }

    /// Waits for UI overlays (sheets/alerts) attached to `mainWindow`.
    @MainActor
    func waitForOverlayCondition(_ app: AppModel, mainWindow: NSWindow?) async {
        switch name {
        case "lyrics":
            await Self.waitUntil {
                app.lyricSearch?.isSearching == false && !(app.lyricSearch?.results.isEmpty ?? true)
                    && (offscreen || mainWindow?.attachedSheet.map(Self.isWindowCompositedOnScreen) == true)
            }
        case "providers", "providers-custom", "melodyPrompt":
            if !offscreen, let mainWindow {
                await Self.waitUntil {
                    guard let sheet = mainWindow.attachedSheet else { return false }
                    sheet.animationBehavior = .none
                    sheet.layoutIfNeeded()
                    sheet.displayIfNeeded()
                    return Self.isWindowCompositedOnScreen(sheet)
                }
            }
        default:
            break
        }
    }

    @MainActor
    func apply(to app: AppModel) async {
        // Screenshots show the window in front, active when the system allows it.
        if !isTest, !offscreen {
            applyAppearance()
            #if DEBUG
            let managedSession = DemoSessionHost.isActive
            #else
            let managedSession = false
            #endif
            if !managedSession {
                NSApp.activate()
                NSApp.windows.filter(\.isVisible).forEach { $0.orderFrontRegardless() }
            }
        }
        let mainWindow = offscreen ? nil : Self.mainWindow()
        if let windowSize, let window = mainWindow {
            if window.appearance?.name != NSApp.appearance?.name {
                window.appearance = NSApp.appearance
            }
            if abs(window.frame.width - windowSize.width) > 1 || abs(window.frame.height - windowSize.height) > 1 {
                window.setContentSize(windowSize)
                if let screen = window.screen ?? NSScreen.main {
                    window.setFrameTopLeftPoint(NSPoint(x: screen.visibleFrame.minX + 16, y: screen.visibleFrame.maxY - 16))
                }
            }
        }
        await applyModelState(to: app)
        await waitForModelCondition(app)
        let targetWindow = await presentOverlayIfNeeded(on: app, mainWindow: mainWindow)
        if !isTest {
            await waitForOverlayCondition(app, mainWindow: mainWindow)
            if !offscreen, let targetWindow {
                await Self.settleWindow(targetWindow, expectedSize: targetWindow === mainWindow ? windowSize : nil)
            }
            app.demoReady = true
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

    @MainActor
    static var lastSettleIters = 0

    /// Waits until layout, window size, sheet frames and toolbar geometry have stopped
    /// changing across consecutive frames, flushing CoreAnimation whenever layout or views
    /// are still dirty.
    @MainActor
    static func settleWindow(_ window: NSWindow, expectedSize: CGSize?) async {
        await Task.yield()
        var lastSignature = ""
        var flushed = false
        for iter in 0..<80 {
            lastSettleIters = iter + 1
            window.layoutIfNeeded()
            window.displayIfNeeded()
            var sheetReady = true
            if let sheet = window.attachedSheet {
                sheet.animationBehavior = .none
                sheet.layoutIfNeeded()
                sheet.displayIfNeeded()
                sheetReady = Self.isWindowCompositedOnScreen(sheet) && !sheet.viewsNeedDisplay
            }
            NSApp.updateWindows()

            let sizeOK: Bool
            if let expectedSize {
                let frameSize = window.frame.size
                let contentSize = window.contentView?.frame.size ?? frameSize
                let widthOK = abs(frameSize.width - expectedSize.width) <= 2 || abs(contentSize.width - expectedSize.width) <= 2
                let heightOK = abs(frameSize.height - expectedSize.height) <= 2 || abs(contentSize.height - expectedSize.height) <= 2
                sizeOK = widthOK && heightOK
            } else {
                sizeOK = window.frame.width > 100 && window.frame.height > 100
            }

            var sig = "\(Int(window.frame.width))x\(Int(window.frame.height))"
            if let sheet = window.attachedSheet {
                sig += "|S:\(Int(sheet.frame.minX)),\(Int(sheet.frame.minY)),\(Int(sheet.frame.width))x\(Int(sheet.frame.height)):\(Int(sheet.alphaValue * 100))"
            }
            #if DEBUG
            sig += "|T:" + ToolbarGeometry(window: window).signature
            #endif

            if sizeOK && sheetReady && flushed && sig == lastSignature {
                return
            }
            CATransaction.flush()
            flushed = true
            lastSignature = sig
            try? await Task.sleep(for: .milliseconds(10))
        }
    }
}

#if DEBUG
/// Single-process demo controller used by `ScreenshotTests` (`-MFDemoToken <token>`).
/// Listens on an ephemeral loopback TCP port (`127.0.0.1:0`) and advertises the port
/// via `/tmp/mf-demo-port-<token>` (read-only for the sandboxed UI test runner).
/// Only compiled in Debug builds and inactive for normal users.
@MainActor
@Observable
final class DemoSessionHost {
    struct Request: Decodable, Sendable {
        var cmd: String?
        var seq: Int
        var state: String?
        var variant: String?
        var width: Int?
        var height: Int?
        var dark: Bool?
        var inspector: Bool?
        var checkGeometry: Bool?
        var listenExpected: Bool?
        var expect: String?
        var fileName: String?
        var pngBase64: String?
    }

    struct RectPayload: Encodable, Sendable {
        var x: Double
        var y: Double
        var width: Double
        var height: Double
        var screenWidth: Double
        var screenHeight: Double
    }

    struct Ready: Encodable, Sendable {
        var seq: Int
        var isSettings: Bool
        var timedOut: Bool?
        var windowFrame: RectPayload?
        var violations: [String]?
        var geometryBase64: String?
        var teardownMs: Int?
        var startMs: Int?
        var geomMs: Int?
        var settleIters: Int?
    }

    nonisolated static let token: String? = {
        let value = UserDefaults.standard.string(forKey: "MFDemoToken")
        return (value?.isEmpty == false) ? value : nil
    }()

    nonisolated static let shotsOutDir: URL? = {
        let value = UserDefaults.standard.string(forKey: "MFShotsOut")
        return (value?.isEmpty == false) ? URL(fileURLWithPath: value!) : nil
    }()

    nonisolated static let shotsLabel: String? = {
        let value = UserDefaults.standard.string(forKey: "MFShotsLabel")
        return (value?.isEmpty == false) ? value : nil
    }()

    nonisolated static var isActive: Bool { token != nil }

    static var shared: DemoSessionHost?

    var app: AppModel
    var rootID = 0

    @ObservationIgnored private let token: String
    @ObservationIgnored private let portFile: URL
    @ObservationIgnored private var listenFD: Int32 = -1
    @ObservationIgnored private var positioned = false
    @ObservationIgnored private var lastVariantKey: String?
    @ObservationIgnored private var savedOpenSettingsAction: (() -> Void)?
    @ObservationIgnored private var savedOpenMainWindowAction: (() -> Void)?

    static func createIfActive() -> DemoSessionHost? {
        guard let token else { return nil }
        let host = DemoSessionHost(token: token)
        shared = host
        return host
    }

    private init(token: String) {
        self.token = token
        self.portFile = URL(fileURLWithPath: "/tmp/mf-demo-port-\(token)")
        if let outDir = Self.shotsOutDir {
            try? FileManager.default.createDirectory(at: outDir, withIntermediateDirectories: true)
            if let label = Self.shotsLabel {
                try? Data((label + "\n").utf8).write(to: outDir.appending(path: "label.txt"), options: .atomic)
            }
        }
        var initial = DemoState(name: "idle")
        initial.reduceMotion = true
        initial.fast = true
        self.app = AppModel(demo: initial)
    }

    func start() {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        guard fd >= 0 else { return }
        var one: Int32 = 1
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, socklen_t(MemoryLayout<Int32>.size))
        var addr = sockaddr_in()
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = 0
        addr.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
        let bindResult = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bindResult == 0, listen(fd, 8) == 0 else {
            close(fd)
            return
        }
        var bound = sockaddr_in()
        var len = socklen_t(MemoryLayout<sockaddr_in>.size)
        let nameResult = withUnsafeMutablePointer(to: &bound) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                getsockname(fd, $0, &len)
            }
        }
        guard nameResult == 0 else {
            close(fd)
            return
        }
        let port = UInt16(bigEndian: bound.sin_port)
        listenFD = fd

        let portURL = portFile
        Task { @MainActor [weak self] in
            guard let self else { return }
            await DemoState.waitUntil(timeout: .seconds(10)) {
                DemoState.mainWindow() != nil && self.app.openSettingsAction != nil
            }
            try? Data("\(port)\n".utf8).write(to: portURL, options: .atomic)
            DispatchQueue.global(qos: .userInteractive).async { [weak self] in
                self?.acceptLoop(listenFD: fd)
            }
        }
    }

    func stop() {
        if listenFD >= 0 {
            close(listenFD)
            listenFD = -1
        }
        try? FileManager.default.removeItem(at: portFile)
    }

    nonisolated private func acceptLoop(listenFD: Int32) {
        while true {
            var clientAddr = sockaddr_in()
            var clientLen = socklen_t(MemoryLayout<sockaddr_in>.size)
            let clientFD = withUnsafeMutablePointer(to: &clientAddr) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    accept(listenFD, $0, &clientLen)
                }
            }
            if clientFD < 0 {
                if errno == EINTR { continue }
                break
            }
            DispatchQueue.global(qos: .userInteractive).async { [weak self] in
                self?.handleClient(fd: clientFD)
                close(clientFD)
            }
        }
    }

    nonisolated private func handleClient(fd: Int32) {
        // First byte selects protocol: 'B' = raw binary PNG saver stream (never touches MainActor),
        // otherwise newline-delimited JSON control channel.
        var firstByte: UInt8 = 0
        guard read(fd, &firstByte, 1) == 1 else { return }
        if firstByte == 0x42 { // 'B'
            handleBinarySaveClient(fd: fd)
            return
        }
        var buffer = Data([firstByte])
        var chunk = [UInt8](repeating: 0, count: 65536)
        while true {
            while let newline = buffer.firstIndex(of: 0x0A) {
                let line = Data(buffer.prefix(upTo: newline))
                buffer.removeSubrange(...newline)
                guard !line.isEmpty else { continue }
                let sem = DispatchSemaphore(value: 0)
                let replyBox = Mutex(Data())
                Task { @MainActor in
                    if let request = try? JSONDecoder().decode(Request.self, from: line) {
                        let ready: Ready
                        if request.cmd == "awaitInteraction" {
                            ready = await self.handleAwaitInteraction(request)
                        } else {
                            ready = await self.handle(request)
                        }
                        if let encoded = try? JSONEncoder().encode(ready) {
                            replyBox.withLock { $0 = encoded + Data([0x0A]) }
                        }
                    }
                    sem.signal()
                }
                sem.wait()
                let replyData = replyBox.withLock { $0 }
                replyData.withUnsafeBytes { raw in
                    guard let base = raw.baseAddress else { return }
                    var sent = 0
                    while sent < raw.count {
                        let w = write(fd, base.advanced(by: sent), raw.count - sent)
                        if w <= 0 { break }
                        sent += w
                    }
                }
            }
            let n = read(fd, &chunk, chunk.count)
            if n <= 0 { break }
            buffer.append(contentsOf: chunk[0..<n])
        }
    }

    nonisolated private func readExact(fd: Int32, count: Int) -> Data? {
        var data = Data(count: count)
        let ok: Bool = data.withUnsafeMutableBytes { raw in
            guard let base = raw.baseAddress else { return false }
            var got = 0
            while got < count {
                let n = read(fd, base.advanced(by: got), count - got)
                if n <= 0 { return false }
                got += n
            }
            return true
        }
        return ok ? data : nil
    }

    nonisolated private func handleBinarySaveClient(fd: Int32) {
        while let header = readExact(fd: fd, count: 8) {
            let nameLen = Int(header.withUnsafeBytes { $0.loadUnaligned(fromByteOffset: 0, as: UInt32.self).bigEndian })
            let dataLen = Int(header.withUnsafeBytes { $0.loadUnaligned(fromByteOffset: 4, as: UInt32.self).bigEndian })
            if nameLen == 0 && dataLen == 0 {
                // Flush acknowledgement: all preceding files are written to disk.
                var ack: UInt8 = 0x4F // 'O'
                _ = write(fd, &ack, 1)
                continue
            }
            guard nameLen > 0, nameLen < 4096, dataLen > 0, dataLen < 64 * 1024 * 1024,
                let nameBytes = readExact(fd: fd, count: nameLen),
                let pngBytes = readExact(fd: fd, count: dataLen),
                let name = String(data: nameBytes, encoding: .utf8)
            else { break }
            if let outDir = Self.shotsOutDir {
                try? pngBytes.write(to: outDir.appending(path: name), options: .atomic)
            }
        }
    }

    private func handle(_ request: Request) async -> Ready {
        let t0 = ContinuousClock.now
        let state = request.state ?? "idle"
        let variantName = request.variant ?? "1180-light"
        let width = request.width ?? 1180
        let height = request.height ?? 760
        let dark = request.dark ?? false
        let inspector = request.inspector ?? true
        let isSettings = state.hasPrefix("settings-")

        // 1. Cleanly tear down the previous state's sheets, alerts, running sessions and Settings window.
        let previous = app
        if let openSettingsAction = previous.openSettingsAction {
            savedOpenSettingsAction = openSettingsAction
        }
        if let openMainWindowAction = previous.openMainWindowAction {
            savedOpenMainWindowAction = openMainWindowAction
        }
        previous.prepareForTermination()
        previous.lyricSearch?.cancel()
        previous.showProviderPanel = false
        previous.showMelodyPrompt = false
        previous.microphonePrePromptSource = nil
        previous.deleteConfirmation = nil
        previous.exportError = nil

        let variantKey = "\(width)x\(height)-\(dark ? 1 : 0)-\(inspector ? 1 : 0)"
        // Keep NavigationSplitView mounted within each variant to avoid tearing down
        // AppKit's split view and toolbar 72 times; remount cleanly on variant boundaries
        // (size, appearance, inspector) so both macOS 15 and macOS 26 reset inspector state.
        let remountRoot = lastVariantKey != variantKey
        lastVariantKey = variantKey

        // On macOS 15, destroying NavigationSplitView via .id(rootID) while LibraryView's
        // .searchable toolbar item is mounted crashes AppKit's NSToolbar teardown. Leave
        // .library and flush one frame first so the search field unmounts cleanly.
        if remountRoot, previous.route == .library {
            previous.libraryPath = []
            previous.library.selection = []
            previous.route = .listen
            CATransaction.flush()
            try? await Task.sleep(for: .milliseconds(16))
        } else {
            previous.libraryPath = []
            previous.library.selection = []
        }

        let mainWindow = DemoState.mainWindow()
        if !isSettings {
            for window in NSApp.windows where window !== mainWindow && window.styleMask.contains(.titled) && window.level == .normal {
                window.orderOut(nil)
                window.close()
            }
        }
        if let mainWindow {
            if mainWindow.attachedSheet != nil || !mainWindow.sheets.isEmpty
                || (!isSettings && DemoState.settingsWindow(excluding: mainWindow) != nil)
            {
                await DemoState.waitUntil(timeout: .milliseconds(600)) {
                    mainWindow.attachedSheet == nil && mainWindow.sheets.isEmpty
                        && (isSettings || DemoState.settingsWindow(excluding: mainWindow) == nil)
                }
            }
            if let sheet = mainWindow.attachedSheet {
                mainWindow.endSheet(sheet)
                await DemoState.waitUntil(timeout: .seconds(2)) {
                    mainWindow.attachedSheet == nil && mainWindow.sheets.isEmpty
                }
            }
        }

        // 2. Apply appearance & window frame before mounting the fresh AppModel.
        let targetAppearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        if NSApp.appearance?.name != targetAppearance?.name {
            NSApp.appearance = targetAppearance
        }
        if let mainWindow {
            mainWindow.animationBehavior = .none
            if mainWindow.appearance?.name != targetAppearance?.name {
                mainWindow.appearance = targetAppearance
            }
            let curSize = mainWindow.frame.size
            let needsResize = abs(curSize.width - CGFloat(width)) > 1 || abs(curSize.height - CGFloat(height)) > 1
            if needsResize || !positioned {
                if needsResize {
                    NSAnimationContext.beginGrouping()
                    NSAnimationContext.current.duration = 0
                    mainWindow.setContentSize(NSSize(width: width, height: height))
                    NSAnimationContext.endGrouping()
                }
                if let screen = mainWindow.screen ?? NSScreen.main {
                    mainWindow.setFrameTopLeftPoint(NSPoint(x: screen.visibleFrame.minX + 16, y: screen.visibleFrame.maxY - 16))
                }
                positioned = true
            }
            if !NSApp.isActive {
                NSApp.activate()
            }
            if NSApp.keyWindow !== mainWindow {
                mainWindow.makeKeyAndOrderFront(nil)
                mainWindow.orderFrontRegardless()
            }
        }

        // 3. Build a brand-new AppModel; remount RootView when required, otherwise start directly.
        let t1 = ContinuousClock.now
        DemoState.lastSettleIters = 0
        var demo = DemoState(name: state)
        demo.windowSize = CGSize(width: width, height: height)
        demo.appearance = dark ? "dark" : "light"
        demo.reduceMotion = true
        demo.fast = true
        demo.inspector = inspector

        let next = AppModel(demo: demo)
        next.openSettingsAction = savedOpenSettingsAction
        next.openMainWindowAction = savedOpenMainWindowAction
        next.windowWidthChanged(CGFloat(width), sidebarShown: true)
        // Populate engine, library and model state off-screen before SwiftUI mounts `next`
        // so the window renders directly into the settled state in a single pass.
        await next.prepareDemoModel()
        // On macOS 15, mounting a fresh NavigationSplitView directly onto `.library`
        // (`.searchable(placement: .toolbar)`) crashes AppKit's toolbar setup; mount
        // `.listen` first if remounting, then transition to `.library`.
        let deferredLibrary = remountRoot && next.route == .library
        let savedRoute = next.route
        let savedLibraryPath = next.libraryPath
        if deferredLibrary {
            next.route = .listen
            next.libraryPath = []
        }
        app = next
        let expectsOverlay = state == "melodyPrompt" || state == "providers" || state == "providers-custom" || state == "lyrics"
        if remountRoot {
            rootID += 1
            if deferredLibrary || expectsOverlay {
                CATransaction.flush()
                try? await Task.sleep(for: .milliseconds(16))
            }
            if deferredLibrary {
                next.route = savedRoute
                next.libraryPath = savedLibraryPath
            }
        } else if expectsOverlay {
            // Let SwiftUI re-bind RootView's .alert/.sheet modifiers to `next` before presenting.
            CATransaction.flush()
            await Task.yield()
        }
        let targetWindow = await demo.presentOverlayIfNeeded(on: next, mainWindow: mainWindow)
        await demo.waitForOverlayCondition(next, mainWindow: mainWindow)
        if let targetWindow {
            await DemoState.settleWindow(targetWindow, expectedSize: targetWindow === mainWindow ? demo.windowSize : nil)
        }
        if expectsOverlay, let mainWindow, mainWindow.attachedSheet.map(DemoState.isWindowCompositedOnScreen) != true {
            return Ready(seq: request.seq, isSettings: isSettings, timedOut: true)
        }
        next.demoReady = true

        let captureWindow: NSWindow? = isSettings ? (DemoState.settingsWindow(excluding: mainWindow) ?? mainWindow) : mainWindow
        if let captureWindow {
            if captureWindow.appearance?.name != targetAppearance?.name {
                captureWindow.appearance = targetAppearance
            }
            if isSettings, !captureWindow.isKeyWindow {
                captureWindow.orderFrontRegardless()
            }
        }

        var framePayload: RectPayload?
        if let captureWindow, let primaryScreen = NSScreen.screens.first ?? captureWindow.screen ?? NSScreen.main {
            let f = captureWindow.frame
            let s = primaryScreen.frame
            framePayload = RectPayload(
                x: f.minX - s.minX,
                y: f.minY - s.minY,
                width: f.width,
                height: f.height,
                screenWidth: s.width,
                screenHeight: s.height
            )
        }

        let t2 = ContinuousClock.now
        var violations: [String]?
        var geometryBase64: String?
        if request.checkGeometry == true, !isSettings, let mainWindow {
            let (json, geomViolations) = ToolbarGeometry(window: mainWindow).checkForScreenshot(
                state: state,
                variant: variantName,
                listenExpected: request.listenExpected ?? true,
                inspectorShown: next.isInspectorPresented
            )
            violations = geomViolations
            if let outDir = Self.shotsOutDir {
                try? json.write(to: outDir.appending(path: "\(state)__\(variantName).json"), options: .atomic)
            } else {
                geometryBase64 = json.base64EncodedString()
            }
        }
        let t3 = ContinuousClock.now
        let ms: (Duration) -> Int = { Int($0.components.seconds * 1000 + $0.components.attoseconds / 1_000_000_000_000_000) }

        return Ready(
            seq: request.seq,
            isSettings: isSettings,
            timedOut: !next.demoReady,
            windowFrame: framePayload,
            violations: violations,
            geometryBase64: geometryBase64,
            teardownMs: ms(t1 - t0),
            startMs: ms(t2 - t1),
            geomMs: ms(t3 - t2),
            settleIters: DemoState.lastSettleIters
        )
    }

    private func handleAwaitInteraction(_ request: Request) async -> Ready {
        let expect = request.expect ?? ""
        let mainWindow = DemoState.mainWindow()
        let satisfied: () -> Bool = {
            let current = self.app
            switch expect {
            case "stage":
                let noBack = mainWindow.map { ToolbarGeometry(window: $0).viewFrame(identifier: "mf.backToStage") == nil } ?? true
                return current.listen.shown == nil && current.listen.stage == .idle && noBack
            case "noMatch-hum":
                return current.listen.stage == .idle && current.listen.source == .hum
            case "hum-answers-chosen":
                return current.listen.shown != nil && current.listen.liveAnswers.isEmpty && current.listen.stage == .idle
            case "speechPrePrompt-notNow":
                return current.listen.stage == .listening && current.listen.voicedSeconds >= 1
            case "library-selection-pinned":
                let targets = current.targetSessionIDs
                return !targets.isEmpty && current.library.allPinned(targets)
            default:
                return true
            }
        }
        await DemoState.waitUntil(timeout: .seconds(6), satisfied)
        let ok = satisfied()
        if let mainWindow {
            await DemoState.settleWindow(mainWindow, expectedSize: nil)
        }
        var framePayload: RectPayload?
        if let mainWindow, let primaryScreen = NSScreen.screens.first ?? mainWindow.screen ?? NSScreen.main {
            let f = mainWindow.frame
            let s = primaryScreen.frame
            framePayload = RectPayload(
                x: f.minX - s.minX,
                y: f.minY - s.minY,
                width: f.width,
                height: f.height,
                screenWidth: s.width,
                screenHeight: s.height
            )
        }
        return Ready(seq: request.seq, isSettings: false, timedOut: !ok, windowFrame: framePayload)
    }
}
#endif
