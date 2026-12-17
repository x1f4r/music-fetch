import AppKit
import Darwin
import XCTest

/// Screenshots of every demo state (`-MFDemoState`) at several window sizes in light and
/// dark, plus toolbar geometry checks. Runs on CI only (it launches the app); the
/// screenshots workflow turns the attachments into a contact sheet.
///
/// Attachment names: `shot__<state>__<variant>__` (PNG) and `geom__<state>__<variant>__`
/// (JSON with the toolbar frames and any violations).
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
        "providers", "lyrics", "melodyPrompt", "library-pinned", "settings-general", "settings-melody", "candidates-unsure",
        "speechPrePrompt", "settings-melody-speech-off", "settings-melody-model", "settings-storage",
    ]
    /// The idle stage hides the toolbar Listen button (the big button is the same action).
    static let statesWithoutToolbarListen: Set<String> = [
        "idle", "noMatch", "failed", "micDenied", "prePrompt", "speechPrePrompt", "listening", "hum", "hum-answers", "matching",
        "captureSilent",
        "providers", "melodyPrompt", "downloading", "lyrics",
    ]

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
        let plan = Self.fullStates.map { ($0, Variant.all) } + Self.pairStates.map { ($0, Variant.pair) }
        let session = DemoSessionClient()
        defer { session.close() }
        for (state, variants) in plan where only?.contains(state) ?? true {
            for variant in variants {
                capture(state, variant, in: session)
                if session.consecutiveTimeouts >= 3 {
                    XCTFail("Aborting testStates after \(session.consecutiveTimeouts) consecutive timeouts")
                    return
                }
            }
        }
    }

    /// Menus, hover, method switching and back navigation, driven like a person would.
    func testInteractions() throws {
        let session = DemoSessionClient()
        defer { session.close() }
        for variant in Variant.pair {
            if session.consecutiveTimeouts >= 3 {
                XCTFail("Aborting testInteractions after \(session.consecutiveTimeouts) consecutive timeouts")
                return
            }
            // The Listen split button's method menu.
            run("result", variant, in: session) { app, window, _ in
                let toolbar = window.toolbars.firstMatch
                let chevron = toolbar.menuButtons["chevron.down"].firstMatch
                if chevron.exists {
                    chevron.click()
                } else {
                    let namedChevron = toolbar.descendants(matching: .any)
                        .matching(NSPredicate(format: "label == %@", "Other Ways to Identify")).firstMatch
                    if namedChevron.exists {
                        namedChevron.click()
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
                _ = self.waitUntil(timeout: 2) { !menuItem.exists }
            }
            // Back from a result to the stage.
            run("result", variant, in: session) { _, window, frame in
                let back = window.toolbars.firstMatch.buttons["mf.backToStage"].firstMatch
                XCTAssertTrue(back.waitForExistence(timeout: 3), "result \(variant.name): no back button")
                back.click()
                let listenBtn = window.buttons["mf.listenButton"].firstMatch
                XCTAssertTrue(listenBtn.waitForExistence(timeout: 3),
                              "result \(variant.name): back did not show the stage")
                XCTAssertTrue(self.waitUntil(timeout: 3) { !back.exists },
                              "result \(variant.name): back button stayed visible")
                self.saveWindow(frame, fallback: window, "result-back", variant, in: session)
            }
            // The sidebar's Listen row returns to the stage too.
            run("result", variant, in: session) { _, window, frame in
                let back = window.toolbars.firstMatch.buttons["mf.backToStage"].firstMatch
                let row = window.outlines.firstMatch.descendants(matching: .any).matching(identifier: "mf.sidebar.listen").firstMatch
                let target = row.exists ? row : self.element("mf.sidebar.listen", in: window)
                XCTAssertTrue(target.exists, "result \(variant.name): no Listen row in the sidebar")
                if target.exists { target.click() }
                XCTAssertTrue(window.buttons["mf.listenButton"].firstMatch.waitForExistence(timeout: 3),
                              "result \(variant.name): the sidebar's Listen row did not show the stage")
                XCTAssertTrue(self.waitUntil(timeout: 3) { !back.exists },
                              "result \(variant.name): back button stayed visible after sidebar Listen")
                self.saveWindow(frame, fallback: window, "result-sidebar-listen", variant, in: session)
            }
            // After no match, a source toggle switches the method without listening.
            run("noMatch", variant, in: session) { _, window, frame in
                let hum = window.buttons["mf.source.hum"].firstMatch
                let tryAgain = window.buttons["mf.action.tryAgain"].firstMatch
                XCTAssertTrue(hum.waitForExistence(timeout: 3), "noMatch \(variant.name): no Hum toggle")
                hum.click()
                XCTAssertTrue(self.waitUntil(timeout: 3) { !tryAgain.exists && (hum.isSelected || (hum.value as? Int) == 1) },
                              "noMatch \(variant.name): Hum toggle did not clear noMatch")
                self.saveWindow(frame, fallback: window, "noMatch-hum", variant, in: session)
            }
            // Clicking a live answer while humming stops and selects it in the final list.
            run("hum-answers", variant, in: session) { _, window, frame in
                let answer = window.buttons.matching(NSPredicate(format: "label BEGINSWITH %@", "Dancing Queen")).firstMatch
                XCTAssertTrue(answer.waitForExistence(timeout: 5), "hum-answers \(variant.name): no live answer")
                guard answer.exists else { return }
                answer.click()
                XCTAssertTrue(window.buttons["mf.humAgain"].firstMatch.waitForExistence(timeout: 6),
                              "hum-answers \(variant.name): the final list did not appear")
                _ = self.waitUntil(timeout: 3) { !answer.exists }
                self.saveWindow(frame, fallback: window, "hum-answers-chosen", variant, in: session)
            }
            // "Not Now" on the speech explanation hums without words.
            run("speechPrePrompt", variant, in: session) { _, window, frame in
                let notNow = window.buttons["mf.action.skipSpeech"].firstMatch
                XCTAssertTrue(notNow.waitForExistence(timeout: 3), "speechPrePrompt \(variant.name): no Not Now")
                guard notNow.exists else { return }
                notNow.click()
                let keepGoing = window.staticTexts["Keep going"].firstMatch
                XCTAssertTrue(keepGoing.waitForExistence(timeout: 5),
                              "speechPrePrompt \(variant.name): humming did not start after Not Now")
                XCTAssertTrue(self.waitUntil(timeout: 3) { !notNow.exists },
                              "speechPrePrompt \(variant.name): Not Now remained visible")
                self.saveWindow(frame, fallback: window, "speechPrePrompt-notNow", variant, in: session)
            }
            // ⌘⇧P pins the whole selection. (Synthetic hover and right clicks don't reach
            // list rows on the runners, so row hover and context menus aren't shot.)
            run("library-selection", variant, in: session) { app, window, frame in
                let pin = window.toolbars.firstMatch.buttons["mf.pin"].firstMatch
                app.typeKey("p", modifierFlags: [.command, .shift])
                XCTAssertTrue(self.waitUntil(timeout: 3) { pin.exists && pin.label == "Unpin" },
                              "library-selection \(variant.name): ⌘⇧P did not pin selection")
                self.saveWindow(frame, fallback: window, "library-selection-pinned", variant, in: session)
            }
        }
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
    }

    private final class DemoSessionClient {
        let token: String
        let portFile: URL
        let directOutput: Bool
        let app: XCUIApplication
        private var seq = 0
        private var launched = false
        private var sockFD: Int32 = -1
        private var recvBuffer = Data()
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

        func ensureConnected() -> Bool {
            if sockFD >= 0 { return true }
            if !launched || (app.state != .runningForeground && app.state != .runningBackground) {
                app.launch()
                launched = true
            }
            var port: UInt16 = 0
            let deadline = Date().addingTimeInterval(25)
            while Date() < deadline {
                if let text = try? String(contentsOf: portFile, encoding: .utf8),
                    let p = UInt16(text.trimmingCharacters(in: .whitespacesAndNewlines)), p > 0
                {
                    port = p
                    break
                }
                RunLoop.current.run(until: Date().addingTimeInterval(0.01))
            }
            guard port > 0 else {
                consecutiveTimeouts += 1
                return false
            }
            let fd = socket(AF_INET, SOCK_STREAM, 0)
            guard fd >= 0 else {
                consecutiveTimeouts += 1
                return false
            }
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
            guard connected == 0 else {
                Darwin.close(fd)
                consecutiveTimeouts += 1
                return false
            }
            sockFD = fd
            return true
        }

        private func sendCommand(_ payload: [String: Any]) -> ReadyResponse? {
            guard ensureConnected() else { return nil }
            guard var data = try? JSONSerialization.data(withJSONObject: payload) else { return nil }
            data.append(0x0A)
            let writeOK: Bool = data.withUnsafeBytes { raw in
                guard let base = raw.baseAddress else { return false }
                var sent = 0
                while sent < raw.count {
                    let w = Darwin.write(sockFD, base.advanced(by: sent), raw.count - sent)
                    if w <= 0 { return false }
                    sent += w
                }
                return true
            }
            guard writeOK else {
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
            guard let response = try? JSONDecoder().decode(ReadyResponse.self, from: line) else {
                consecutiveTimeouts += 1
                return nil
            }
            return response
        }

        func switchTo(_ state: String, _ variant: Variant, checkGeometry: Bool, listenExpected: Bool) -> ReadyResponse? {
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
            guard let response = sendCommand(payload), response.seq == seq, response.timedOut != true else {
                consecutiveTimeouts += 1
                return nil
            }
            consecutiveTimeouts = 0
            return response
        }

        func savePng(_ pngData: Data, fileName: String) {
            guard directOutput else { return }
            seq += 1
            let payload: [String: Any] = [
                "cmd": "savePng",
                "seq": seq,
                "fileName": fileName,
                "pngBase64": pngData.base64EncodedString(),
            ]
            _ = sendCommand(payload)
        }

        private func resetSocket() {
            if sockFD >= 0 {
                Darwin.close(sockFD)
                sockFD = -1
            }
            recvBuffer.removeAll(keepingCapacity: false)
        }

        func close() {
            resetSocket()
            if launched { app.terminate() }
        }
    }

    private func waitUntil(timeout: TimeInterval, _ condition: () -> Bool) -> Bool {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if condition() { return true }
            RunLoop.current.run(until: Date().addingTimeInterval(0.02))
        }
        return condition()
    }

    private func run(
        _ state: String,
        _ variant: Variant,
        in session: DemoSessionClient,
        _ body: (XCUIApplication, XCUIElement, RectPayload?) -> Void
    ) {
        guard let ready = session.switchTo(state, variant, checkGeometry: false, listenExpected: false) else {
            XCTFail("\(state) \(variant.name): the demo state never became ready")
            return
        }
        let window = session.app.windows.firstMatch
        guard window.waitForExistence(timeout: 5) else {
            XCTFail("\(state) \(variant.name): no window")
            return
        }
        body(session.app, window, ready.windowFrame)
    }

    private func capture(_ state: String, _ variant: Variant, in session: DemoSessionClient) {
        let checkGeom = !state.hasPrefix("settings-")
        let listenExpected = !Self.statesWithoutToolbarListen.contains(state)
        guard let ready = session.switchTo(state, variant, checkGeometry: checkGeom, listenExpected: listenExpected) else {
            XCTFail("\(state) \(variant.name): the demo state never became ready")
            return
        }
        saveWindow(ready.windowFrame, fallback: nil, state, variant, in: session)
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
    }

    // MARK: - Attachments

    private func saveWindow(
        _ frame: RectPayload?,
        fallback: XCUIElement?,
        _ state: String,
        _ variant: Variant,
        in session: DemoSessionClient
    ) {
        if let frame, let png = captureWindowPNG(frame: frame) {
            if session.directOutput {
                session.savePng(png, fileName: "\(state)__\(variant.name).png")
            } else {
                let attachment = XCTAttachment(data: png, uniformTypeIdentifier: "public.png")
                attachment.name = "shot__\(state)__\(variant.name)__"
                attachment.lifetime = .keepAlways
                add(attachment)
            }
            return
        }
        let target = fallback ?? session.app.windows.firstMatch
        let shot = target.screenshot()
        if session.directOutput {
            session.savePng(shot.pngRepresentation, fileName: "\(state)__\(variant.name).png")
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
            session.savePng(shot.pngRepresentation, fileName: "\(state)__\(variant.name).png")
        } else {
            let attachment = XCTAttachment(screenshot: shot)
            attachment.name = "shot__\(state)__\(variant.name)__"
            attachment.lifetime = .keepAlways
            add(attachment)
        }
    }

    private func captureWindowPNG(frame: RectPayload) -> Data? {
        guard frame.screenWidth > 0, frame.screenHeight > 0, frame.width > 1, frame.height > 1 else { return nil }
        let screenImage = XCUIScreen.main.screenshot().image
        guard let cg = screenImage.cgImage(forProposedRect: nil, context: nil, hints: nil) else { return nil }
        let scaleX = CGFloat(cg.width) / CGFloat(frame.screenWidth)
        let scaleY = CGFloat(cg.height) / CGFloat(frame.screenHeight)
        let x = round(CGFloat(frame.x) * scaleX)
        let y = round(CGFloat(frame.screenHeight - (frame.y + frame.height)) * scaleY)
        let w = round(CGFloat(frame.width) * scaleX)
        let h = round(CGFloat(frame.height) * scaleY)
        let crop = CGRect(x: x, y: y, width: w, height: h)
            .intersection(CGRect(x: 0, y: 0, width: cg.width, height: cg.height))
        guard crop.width > 1, crop.height > 1, let cropped = cg.cropping(to: crop) else { return nil }
        let rep = NSBitmapImageRep(cgImage: cropped)
        return rep.representation(using: .png, properties: [:])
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
