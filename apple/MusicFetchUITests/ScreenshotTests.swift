import AppKit
import Darwin
import ImageIO
import UniformTypeIdentifiers
import XCTest

/// Screenshots of every demo state (`-MFDemoState`) at several window sizes in light and
/// dark, plus toolbar geometry checks. Runs on CI only (it launches the app); the
/// screenshots workflow collects the PNGs and geometry JSONs into a contact sheet.
///
/// Output names: `<state>__<variant>.png` and `<state>__<variant>.json` (or
/// `shot__<state>__<variant>__` / `geom__<state>__<variant>__` attachments when run
/// without direct output configured).
final class ScreenshotTests: XCTestCase {
    struct Variant {
        var name: String
        var width: Int
        var height = 760
        var dark = false
        var inspector = true

        static let regular = Variant(name: "1180-light", width: 1180)
        static let regularDark = Variant(name: "1180-dark", width: 1180, dark: true)
        static let narrow = Variant(name: "1000-light", width: 1000)
        static let wide = Variant(name: "1440-dark-noinspector", width: 1440, dark: true, inspector: false)

        static let all: [Variant] = [.regular, .regularDark, .narrow, .wide]
        static let pair: [Variant] = [.regular, .regularDark]
    }

    /// States shown at every size, and states where light and dark at 1180 are enough.
    static let fullStates = ["idle", "result", "candidates", "mix", "library", "library-selection", "session", "noMatch"]
    static let pairStates = [
        "listening", "hum", "hum-answers", "matching", "collection", "failed", "micDenied", "prePrompt", "captureSilent",
        "providers", "lyrics", "melodyPrompt", "library-pinned", "candidates-unsure", "speechPrePrompt",
    ]
    /// Settings panes in ascending window height order so light and dark both match their natural size.
    static let settingsStates = [
        "settings-general", "settings-storage", "settings-melody", "settings-melody-speech-off", "settings-melody-model",
    ]
    /// The idle stage hides the toolbar Listen button (the big button is the same action).
    static let statesWithoutToolbarListen: Set<String> = [
        "idle", "noMatch", "failed", "micDenied", "prePrompt", "speechPrePrompt", "listening", "hum", "hum-answers", "matching",
        "captureSilent",
        "providers", "melodyPrompt", "downloading", "lyrics",
    ]

    private static var sharedSession: DemoSessionClient?

    /// Optional CI shard ("1" = 1180/1000 main states, "2" = interactions + 1440 wide + settings, "all" = everything).
    private static let shotShard: String = {
        if let env = ProcessInfo.processInfo.environment["MF_SHOT_SHARD"]?.trimmingCharacters(in: .whitespacesAndNewlines),
            !env.isEmpty
        {
            return env
        }
        if let cfg = try? String(contentsOfFile: "/tmp/mf-shots-out.txt", encoding: .utf8) {
            let lines = cfg.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
            if lines.count > 2 {
                let value = lines[2].trimmingCharacters(in: .whitespacesAndNewlines)
                if !value.isEmpty { return value }
            }
        }
        return "all"
    }()

    private static func session() -> DemoSessionClient {
        if let existing = sharedSession { return existing }
        let created = DemoSessionClient()
        sharedSession = created
        return created
    }

    override class func tearDown() {
        sharedSession?.close()
        sharedSession = nil
        super.tearDown()
    }

    override func setUp() {
        continueAfterFailure = true
    }

    /// The screen the runner gives us, for the contact sheet's notes.
    func testScreen() throws {
        let size = XCUIScreen.main.screenshot().image.size
        let attachment = XCTAttachment(string: "\(Int(size.width)) x \(Int(size.height))")
        attachment.name = "screen"
        attachment.lifetime = .keepAlways
        add(attachment)
        XCTAssertGreaterThanOrEqual(size.width, 1480, "the screen is too small for the 1440 pt variants")
    }

    func testStates() throws {
        let only = ProcessInfo.processInfo.environment["MF_SHOT_STATES"].map { Set($0.split(separator: ",").map(String.init)) }
        // Group by variant so the app only changes window size / light-dark 3 times
        // instead of 32 resizes and 68 appearance switches.
        let mainPairs: [(String, Variant)] = [
            Variant.regular, Variant.regularDark, Variant.narrow, Variant.wide,
        ].flatMap { variant -> [(String, Variant)] in
            let states = (variant.name == Variant.regular.name || variant.name == Variant.regularDark.name)
                ? (Self.fullStates + Self.pairStates)
                : Self.fullStates
            return states.filter { only?.contains($0) ?? true }.map { ($0, variant) }
        }
        let settingsPairs: [(String, Variant)] = Self.settingsStates
            .filter { only?.contains($0) ?? true }
            .flatMap { state in Variant.pair.map { (state, $0) } }
        let orderedPairs: [(String, Variant)] = switch Self.shotShard {
        case "1": mainPairs.filter { $0.1.name != Variant.wide.name }
        case "2": mainPairs.filter { $0.1.name == Variant.wide.name } + settingsPairs
        default: mainPairs + settingsPairs
        }
        let session = Self.session()
        var switchTime: TimeInterval = 0
        var grabTime: TimeInterval = 0
        var tdMs = 0
        var stMs = 0
        var gmMs = 0
        var maxIters = 0
        var sumIters = 0
        var slowest: [(TimeInterval, String)] = []
        for (state, variant) in orderedPairs {
            let s0 = Date()
            if let ready = capture(state, variant, in: session, switchTime: &switchTime, grabTime: &grabTime) {
                tdMs += ready.teardownMs ?? 0
                stMs += ready.startMs ?? 0
                gmMs += ready.geomMs ?? 0
                let iters = ready.settleIters ?? 0
                sumIters += iters
                if iters > maxIters { maxIters = iters }
            }
            slowest.append((Date().timeIntervalSince(s0), "\(state)/\(variant.name)"))
            if session.consecutiveTimeouts >= 3 {
                XCTFail("Aborting testStates after \(session.consecutiveTimeouts) consecutive timeouts")
                return
            }
        }
        let t0 = Date()
        session.flushSaves()
        let flushTime = Date().timeIntervalSince(t0)
        let top5 = slowest.sorted { $0.0 > $1.0 }.prefix(5).map { String(format: "%@=%.2fs", $0.1, $0.0) }.joined(separator: " ")
        print(String(
            format: "timing: testStates=%d switch=%.2fs (td=%.2fs start=%.2fs geom=%.2fs iters=%d/%d) grab=%.2fs flush=%.2fs top=[%@]",
            orderedPairs.count, switchTime, Double(tdMs) / 1000, Double(stMs) / 1000, Double(gmMs) / 1000,
            sumIters, maxIters, grabTime, flushTime, top5
        ))
    }

    /// Menus, hover, method switching and back navigation, driven like a person would.
    func testInteractions() throws {
        if Self.shotShard == "1" { return }
        let tStart = Date()
        let session = Self.session()
        var windowReady = false
        var stepTimes: [(String, TimeInterval)] = []
        let timed: (String, () -> Void) -> Void = { label, block in
            let s0 = Date()
            block()
            stepTimes.append((label, Date().timeIntervalSince(s0)))
        }
        for variant in Variant.pair {
            if session.consecutiveTimeouts >= 3 {
                XCTFail("Aborting testInteractions after \(session.consecutiveTimeouts) consecutive timeouts")
                return
            }
            // The Listen split button's method menu.
            timed("menu/\(variant.name)") {
                run("result", variant, in: session, windowReady: &windowReady) { app, window, _ in
                    let toolbar = window.toolbars.firstMatch
                    let namedMenu = toolbar.menuButtons["Other Ways to Identify"].firstMatch
                    if namedMenu.exists {
                        namedMenu.click()
                    } else {
                        let chevron = toolbar.menuButtons["chevron.down"].firstMatch
                        if chevron.exists {
                            chevron.click()
                        } else if let listen = self.toolbarListen(in: window) {
                            listen.coordinate(withNormalizedOffset: CGVector(dx: 0.93, dy: 0.5)).click()
                        } else {
                            XCTFail("result \(variant.name): no toolbar Listen")
                            return
                        }
                    }
                    let menuItem = app.menuItems["Identify Link…"].firstMatch
                    XCTAssertTrue(menuItem.waitForExistence(timeout: 3), "listen-menu \(variant.name): method menu did not open")
                    self.saveScreen("listen-menu", variant, in: session)
                    app.typeKey(.escape, modifierFlags: [])
                }
            }
            // Back from a result to the stage.
            timed("back/\(variant.name)") {
                run("result", variant, in: session, windowReady: &windowReady) { _, window, frame in
                    let back = window.toolbars.firstMatch.buttons["mf.backToStage"].firstMatch
                    back.click()
                    let settled = session.awaitInteraction(expect: "stage")
                    XCTAssertNotNil(settled, "result \(variant.name): back did not return to the stage")
                    self.saveWindow(settled?.windowFrame ?? frame, fallback: window, "result-back", variant, in: session)
                }
            }
            // The sidebar's Listen row returns to the stage too.
            timed("sidebar/\(variant.name)") {
                run("result", variant, in: session, windowReady: &windowReady) { _, window, frame in
                    let target = window.outlines.firstMatch.descendants(matching: .any).matching(identifier: "mf.sidebar.listen").firstMatch
                    target.click()
                    let settled = session.awaitInteraction(expect: "stage")
                    XCTAssertNotNil(settled, "result \(variant.name): the sidebar's Listen row did not return to the stage")
                    self.saveWindow(settled?.windowFrame ?? frame, fallback: window, "result-sidebar-listen", variant, in: session)
                }
            }
            // After no match, a source toggle switches the method without listening.
            timed("hum/\(variant.name)") {
                run("noMatch", variant, in: session, windowReady: &windowReady) { _, window, frame in
                    let hum = self.element("mf.source.hum", in: window)
                    hum.click()
                    let settled = session.awaitInteraction(expect: "noMatch-hum")
                    XCTAssertNotNil(settled, "noMatch \(variant.name): Hum toggle did not clear noMatch")
                    self.saveWindow(settled?.windowFrame ?? frame, fallback: window, "noMatch-hum", variant, in: session)
                }
            }
            // Clicking a live answer while humming stops and selects it in the final list.
            timed("liveAns/\(variant.name)") {
                run("hum-answers", variant, in: session, windowReady: &windowReady) { _, window, frame in
                    let answer = window.groups["mf.liveAnswers"].buttons.matching(NSPredicate(format: "label BEGINSWITH %@", "Dancing Queen")).firstMatch
                    answer.click()
                    let settled = session.awaitInteraction(expect: "hum-answers-chosen")
                    XCTAssertNotNil(settled, "hum-answers \(variant.name): the final list did not appear")
                    self.saveWindow(settled?.windowFrame ?? frame, fallback: window, "hum-answers-chosen", variant, in: session)
                }
            }
            // "Not Now" on the speech explanation hums without words.
            timed("speech/\(variant.name)") {
                run("speechPrePrompt", variant, in: session, windowReady: &windowReady) { _, window, frame in
                    let notNow = window.buttons["mf.action.skipSpeech"].firstMatch
                    notNow.click()
                    let settled = session.awaitInteraction(expect: "speechPrePrompt-notNow")
                    XCTAssertNotNil(settled, "speechPrePrompt \(variant.name): humming did not start after Not Now")
                    self.saveWindow(settled?.windowFrame ?? frame, fallback: window, "speechPrePrompt-notNow", variant, in: session)
                }
            }
            // ⌘⇧P pins the whole selection. (Synthetic hover and right clicks don't reach
            // list rows on the runners, so row hover and context menus aren't shot.)
            timed("pin/\(variant.name)") {
                run("library-selection", variant, in: session, windowReady: &windowReady) { app, window, frame in
                    app.typeKey("p", modifierFlags: [.command, .shift])
                    let settled = session.awaitInteraction(expect: "library-selection-pinned")
                    XCTAssertNotNil(settled, "library-selection \(variant.name): ⌘⇧P did not pin selection")
                    self.saveWindow(settled?.windowFrame ?? frame, fallback: window, "library-selection-pinned", variant, in: session)
                }
            }
        }
        session.flushSaves()
        let breakdown = stepTimes.map { String(format: "%@=%.2fs", $0.0, $0.1) }.joined(separator: " ")
        print(String(format: "timing: testInteractions=%.2fs [%@]", Date().timeIntervalSince(tStart), breakdown))
    }

    // MARK: - Running states

    private struct RectPayload: Decodable {
        var x: Double
        var y: Double
        var width: Double
        var height: Double
        var screenWidth: Double
        var screenHeight: Double
    }

    private struct ReadyResponse: Decodable {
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

    private final class DemoSessionClient {
        let token: String
        let portFile: URL
        let directOutput: Bool
        let app: XCUIApplication
        private var seq = 0
        private var launched = false
        private var port: UInt16 = 0
        private var sockFD: Int32 = -1
        private var saveFD: Int32 = -1
        private var recvBuffer = Data()
        private let saveQueue = DispatchQueue(label: "local.musicfetch.demo.save", qos: .userInitiated)
        private let saveGroup = DispatchGroup()
        private(set) var consecutiveTimeouts = 0

        init() {
            token = UUID().uuidString
            portFile = URL(fileURLWithPath: "/tmp/mf-demo-port-\(token)")
            let env = ProcessInfo.processInfo.environment
            var outDir = env["MF_SHOTS_OUT"]
            var label = env["MF_SHOTS_LABEL"]
            if (outDir ?? "").isEmpty,
                let cfg = try? String(contentsOfFile: "/tmp/mf-shots-out.txt", encoding: .utf8)
            {
                let lines = cfg.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
                if let first = lines.first, !first.isEmpty { outDir = first }
                if lines.count > 1, !lines[1].isEmpty { label = lines[1] }
            }
            directOutput = (outDir?.isEmpty == false)
            app = XCUIApplication()
            var args = [
                "-MFDemoToken", token,
                "-MFReduceMotion", "YES",
                "-MFDemoFast", "YES",
                "-ApplePersistenceIgnoreState", "YES",
            ]
            if let outDir, !outDir.isEmpty {
                args += ["-MFShotsOut", outDir]
            }
            if let label, !label.isEmpty {
                args += ["-MFShotsLabel", label]
            }
            app.launchArguments = args
        }

        private func openLoopbackSocket(port: UInt16) -> Int32 {
            let fd = socket(AF_INET, SOCK_STREAM, 0)
            guard fd >= 0 else { return -1 }
            var tv = timeval(tv_sec: 25, tv_usec: 0)
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, socklen_t(MemoryLayout<timeval>.size))
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, socklen_t(MemoryLayout<timeval>.size))
            var addr = sockaddr_in()
            addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
            addr.sin_family = sa_family_t(AF_INET)
            addr.sin_port = port.bigEndian
            addr.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
            let connected = withUnsafePointer(to: &addr) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    Darwin.connect(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                }
            }
            if connected != 0 {
                Darwin.close(fd)
                return -1
            }
            return fd
        }

        private func writeAll(fd: Int32, data: Data) -> Bool {
            data.withUnsafeBytes { raw in
                guard let base = raw.baseAddress else { return false }
                var sent = 0
                while sent < raw.count {
                    let w = Darwin.write(fd, base.advanced(by: sent), raw.count - sent)
                    if w <= 0 { return false }
                    sent += w
                }
                return true
            }
        }

        func ensureConnected() -> Bool {
            if sockFD >= 0 { return true }
            if !launched || (app.state != .runningForeground && app.state != .runningBackground) {
                app.launch()
                launched = true
            }
            var foundPort: UInt16 = 0
            let deadline = Date().addingTimeInterval(25)
            while Date() < deadline {
                if let text = try? String(contentsOf: portFile, encoding: .utf8),
                    let p = UInt16(text.trimmingCharacters(in: .whitespacesAndNewlines)), p > 0
                {
                    foundPort = p
                    break
                }
                RunLoop.current.run(until: Date().addingTimeInterval(0.01))
            }
            guard foundPort > 0 else {
                consecutiveTimeouts += 1
                return false
            }
            let fd = openLoopbackSocket(port: foundPort)
            guard fd >= 0 else {
                consecutiveTimeouts += 1
                return false
            }
            port = foundPort
            sockFD = fd
            if directOutput {
                let sfd = openLoopbackSocket(port: foundPort)
                if sfd >= 0 {
                    var magic: UInt8 = 0x42 // 'B' binary saver channel
                    if Darwin.write(sfd, &magic, 1) == 1 {
                        saveFD = sfd
                    } else {
                        Darwin.close(sfd)
                    }
                }
            }
            return true
        }

        func switchTo(_ state: String, _ variant: Variant, checkGeometry: Bool, listenExpected: Bool) -> ReadyResponse? {
            guard ensureConnected() else { return nil }
            seq += 1
            let payload: [String: Any] = [
                "seq": seq,
                "state": state,
                "variant": variant.name,
                "width": variant.width,
                "height": variant.height,
                "dark": variant.dark,
                "inspector": variant.inspector,
                "checkGeometry": checkGeometry,
                "listenExpected": listenExpected,
            ]
            guard var data = try? JSONSerialization.data(withJSONObject: payload) else { return nil }
            data.append(0x0A)
            guard writeAll(fd: sockFD, data: data) else {
                resetSocket()
                consecutiveTimeouts += 1
                return nil
            }
            var chunk = [UInt8](repeating: 0, count: 4096)
            while recvBuffer.firstIndex(of: 0x0A) == nil {
                let n = Darwin.read(sockFD, &chunk, chunk.count)
                if n <= 0 {
                    resetSocket()
                    consecutiveTimeouts += 1
                    return nil
                }
                recvBuffer.append(contentsOf: chunk[0..<n])
            }
            guard let newline = recvBuffer.firstIndex(of: 0x0A) else { return nil }
            let line = recvBuffer.prefix(upTo: newline)
            recvBuffer.removeSubrange(...newline)
            guard let response = try? JSONDecoder().decode(ReadyResponse.self, from: line),
                response.seq == seq, response.timedOut != true
            else {
                consecutiveTimeouts += 1
                return nil
            }
            consecutiveTimeouts = 0
            return response
        }

        func awaitInteraction(expect: String) -> ReadyResponse? {
            guard ensureConnected() else { return nil }
            seq += 1
            let payload: [String: Any] = [
                "cmd": "awaitInteraction",
                "seq": seq,
                "expect": expect,
            ]
            guard var data = try? JSONSerialization.data(withJSONObject: payload) else { return nil }
            data.append(0x0A)
            guard writeAll(fd: sockFD, data: data) else {
                resetSocket()
                return nil
            }
            var chunk = [UInt8](repeating: 0, count: 4096)
            while recvBuffer.firstIndex(of: 0x0A) == nil {
                let n = Darwin.read(sockFD, &chunk, chunk.count)
                if n <= 0 {
                    resetSocket()
                    return nil
                }
                recvBuffer.append(contentsOf: chunk[0..<n])
            }
            guard let newline = recvBuffer.firstIndex(of: 0x0A) else { return nil }
            let line = recvBuffer.prefix(upTo: newline)
            recvBuffer.removeSubrange(...newline)
            guard let response = try? JSONDecoder().decode(ReadyResponse.self, from: line),
                response.seq == seq, response.timedOut != true
            else {
                return nil
            }
            return response
        }

        /// Crops, encodes and streams an XCUIScreenshot over the background binary saver
        /// channel so CGImage extraction, cropping and PNG compression run in parallel
        /// with the next state switch.
        func enqueueCropSave(screenshot: XCUIScreenshot, frame: RectPayload, fileName: String) {
            guard directOutput, saveFD >= 0 else { return }
            let fd = saveFD
            saveGroup.enter()
            saveQueue.async {
                defer { self.saveGroup.leave() }
                guard let cropped = ScreenshotTests.cropWindowCGImage(screenshot: screenshot, frame: frame),
                    let png = Self.encodePNG(cropped)
                else { return }
                self.sendBinaryFile(fd: fd, fileName: fileName, png: png)
            }
        }

        func enqueueSave(pngData: Data, fileName: String) {
            guard directOutput, saveFD >= 0 else { return }
            let fd = saveFD
            saveGroup.enter()
            saveQueue.async {
                defer { self.saveGroup.leave() }
                self.sendBinaryFile(fd: fd, fileName: fileName, png: pngData)
            }
        }

        func flushSaves() {
            saveGroup.wait()
            guard directOutput, saveFD >= 0 else { return }
            let fd = saveFD
            saveQueue.sync {
                let zeroHeader = Data(repeating: 0, count: 8)
                if self.writeAll(fd: fd, data: zeroHeader) {
                    var ack: UInt8 = 0
                    _ = Darwin.read(fd, &ack, 1)
                }
            }
        }

        private func sendBinaryFile(fd: Int32, fileName: String, png: Data) {
            let nameData = Data(fileName.utf8)
            var header = Data(capacity: 8)
            var nameLen = UInt32(nameData.count).bigEndian
            var dataLen = UInt32(png.count).bigEndian
            withUnsafeBytes(of: &nameLen) { header.append(contentsOf: $0) }
            withUnsafeBytes(of: &dataLen) { header.append(contentsOf: $0) }
            _ = writeAll(fd: fd, data: header)
            _ = writeAll(fd: fd, data: nameData)
            _ = writeAll(fd: fd, data: png)
        }

        static func encodePNG(_ cgImage: CGImage) -> Data? {
            let out = NSMutableData()
            guard let dest = CGImageDestinationCreateWithData(out, UTType.png.identifier as CFString, 1, nil) else {
                return nil
            }
            CGImageDestinationAddImage(dest, cgImage, nil)
            guard CGImageDestinationFinalize(dest) else { return nil }
            return out as Data
        }

        private func resetSocket() {
            if sockFD >= 0 {
                Darwin.close(sockFD)
                sockFD = -1
            }
            if saveFD >= 0 {
                Darwin.close(saveFD)
                saveFD = -1
            }
            recvBuffer.removeAll(keepingCapacity: false)
        }

        func close() {
            flushSaves()
            resetSocket()
            if launched { app.terminate() }
        }
    }

    private func run(
        _ state: String,
        _ variant: Variant,
        in session: DemoSessionClient,
        windowReady: inout Bool,
        _ body: (XCUIApplication, XCUIElement, RectPayload?) -> Void
    ) {
        guard let ready = session.switchTo(state, variant, checkGeometry: false, listenExpected: false) else {
            XCTFail("\(state) \(variant.name): the demo state never became ready")
            return
        }
        let window = session.app.windows.firstMatch
        if !windowReady {
            guard window.waitForExistence(timeout: 5) else {
                XCTFail("\(state) \(variant.name): no window")
                return
            }
            windowReady = true
        }
        body(session.app, window, ready.windowFrame)
    }

    @discardableResult
    private func capture(
        _ state: String,
        _ variant: Variant,
        in session: DemoSessionClient,
        switchTime: inout TimeInterval,
        grabTime: inout TimeInterval
    ) -> ReadyResponse? {
        let checkGeom = !state.hasPrefix("settings-")
        let listenExpected = !Self.statesWithoutToolbarListen.contains(state)
        let t0 = Date()
        guard let ready = session.switchTo(state, variant, checkGeometry: checkGeom, listenExpected: listenExpected) else {
            XCTFail("\(state) \(variant.name): the demo state never became ready")
            return nil
        }
        let t1 = Date()
        switchTime += t1.timeIntervalSince(t0)
        saveWindow(ready.windowFrame, fallback: nil, state, variant, in: session)
        grabTime += Date().timeIntervalSince(t1)
        if let violations = ready.violations {
            for violation in violations {
                XCTFail("\(state) \(variant.name): \(violation)")
            }
        }
        if !session.directOutput, let b64 = ready.geometryBase64, let data = Data(base64Encoded: b64) {
            let attachment = XCTAttachment(data: data, uniformTypeIdentifier: "public.json")
            attachment.name = "geom__\(state)__\(variant.name)__"
            attachment.lifetime = .keepAlways
            add(attachment)
        }
        return ready
    }

    // MARK: - Attachments

    private func saveWindow(
        _ frame: RectPayload?,
        fallback: XCUIElement?,
        _ state: String,
        _ variant: Variant,
        in session: DemoSessionClient
    ) {
        if let frame, frame.screenWidth > 0, frame.screenHeight > 0, frame.width > 1, frame.height > 1 {
            let shot = XCUIScreen.main.screenshot()
            if session.directOutput {
                session.enqueueCropSave(screenshot: shot, frame: frame, fileName: "\(state)__\(variant.name).png")
                return
            }
            if let cropped = Self.cropWindowCGImage(screenshot: shot, frame: frame),
                let png = DemoSessionClient.encodePNG(cropped)
            {
                let attachment = XCTAttachment(data: png, uniformTypeIdentifier: "public.png")
                attachment.name = "shot__\(state)__\(variant.name)__"
                attachment.lifetime = .keepAlways
                add(attachment)
                return
            }
        }
        let target = fallback ?? session.app.windows.firstMatch
        let shot = target.screenshot()
        if session.directOutput {
            session.enqueueSave(pngData: shot.pngRepresentation, fileName: "\(state)__\(variant.name).png")
        } else {
            let attachment = XCTAttachment(screenshot: shot)
            attachment.name = "shot__\(state)__\(variant.name)__"
            attachment.lifetime = .keepAlways
            add(attachment)
        }
    }

    private func saveScreen(_ state: String, _ variant: Variant, in session: DemoSessionClient) {
        let shot = XCUIScreen.main.screenshot()
        if session.directOutput {
            session.enqueueSave(pngData: shot.pngRepresentation, fileName: "\(state)__\(variant.name).png")
        } else {
            let attachment = XCTAttachment(screenshot: shot)
            attachment.name = "shot__\(state)__\(variant.name)__"
            attachment.lifetime = .keepAlways
            add(attachment)
        }
    }

    private static func cropWindowCGImage(screenshot: XCUIScreenshot, frame: RectPayload) -> CGImage? {
        guard frame.screenWidth > 0, frame.screenHeight > 0, frame.width > 1, frame.height > 1 else { return nil }
        let screenImage = screenshot.image
        guard let cg = screenImage.cgImage(forProposedRect: nil, context: nil, hints: nil) else { return nil }
        let scaleX = CGFloat(cg.width) / CGFloat(frame.screenWidth)
        let scaleY = CGFloat(cg.height) / CGFloat(frame.screenHeight)
        let x = round(CGFloat(frame.x) * scaleX)
        let y = round(CGFloat(frame.screenHeight - (frame.y + frame.height)) * scaleY)
        let w = round(CGFloat(frame.width) * scaleX)
        let h = round(CGFloat(frame.height) * scaleY)
        let crop = CGRect(x: x, y: y, width: w, height: h)
            .intersection(CGRect(x: 0, y: 0, width: cg.width, height: cg.height))
        guard crop.width > 1, crop.height > 1 else { return nil }
        return cg.cropping(to: crop)
    }

    // MARK: - Helpers

    private func element(_ identifier: String, in root: XCUIElement) -> XCUIElement {
        root.descendants(matching: .any).matching(identifier: identifier).firstMatch
    }

    private func toolbarListen(in window: XCUIElement) -> XCUIElement? {
        let toolbar = window.toolbars.firstMatch
        let button = toolbar.buttons["mf.listen"].firstMatch
        if button.exists { return button }
        let any = element("mf.listen", in: toolbar)
        return any.exists ? any : nil
    }
}
