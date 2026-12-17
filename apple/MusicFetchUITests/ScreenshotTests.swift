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
            run("result", variant, in: session) { app, window in
                guard let listen = self.toolbarListen(in: window) else {
                    XCTFail("result \(variant.name): no toolbar Listen")
                    return
                }
                let chevron = window.toolbars.firstMatch.descendants(matching: .any)
                    .matching(NSPredicate(format: "label == %@", "Other Ways to Identify")).firstMatch
                if chevron.exists {
                    chevron.click()
                } else {
                    listen.coordinate(withNormalizedOffset: CGVector(dx: 0.93, dy: 0.5)).click()
                }
                let menuItem = app.menuItems["Identify Link…"].firstMatch
                XCTAssertTrue(menuItem.waitForExistence(timeout: 3), "listen-menu \(variant.name): method menu did not open")
                self.attachScreen("listen-menu", variant)
                app.typeKey(.escape, modifierFlags: [])
                _ = self.waitUntil(timeout: 2) { !menuItem.exists }
            }
            // Back from a result to the stage.
            run("result", variant, in: session) { _, window in
                let back = self.element("mf.backToStage", in: window)
                XCTAssertTrue(back.waitForExistence(timeout: 3), "result \(variant.name): no back button")
                back.click()
                XCTAssertTrue(self.element("mf.listenButton", in: window).waitForExistence(timeout: 3),
                              "result \(variant.name): back did not show the stage")
                XCTAssertTrue(self.waitUntil(timeout: 3) { !back.exists },
                              "result \(variant.name): back button stayed visible")
                self.attachWindow(window, "result-back", variant)
            }
            // The sidebar's Listen row returns to the stage too.
            run("result", variant, in: session) { _, window in
                let back = self.element("mf.backToStage", in: window)
                let row = self.element("mf.sidebar.listen", in: window)
                XCTAssertTrue(row.exists, "result \(variant.name): no Listen row in the sidebar")
                if row.exists { row.click() }
                XCTAssertTrue(self.element("mf.listenButton", in: window).waitForExistence(timeout: 3),
                              "result \(variant.name): the sidebar's Listen row did not show the stage")
                XCTAssertTrue(self.waitUntil(timeout: 3) { !back.exists },
                              "result \(variant.name): back button stayed visible after sidebar Listen")
                self.attachWindow(window, "result-sidebar-listen", variant)
            }
            // After no match, a source toggle switches the method without listening.
            run("noMatch", variant, in: session) { _, window in
                let hum = self.element("mf.source.hum", in: window)
                let tryAgain = self.element("mf.action.tryAgain", in: window)
                XCTAssertTrue(hum.waitForExistence(timeout: 3), "noMatch \(variant.name): no Hum toggle")
                hum.click()
                XCTAssertTrue(self.waitUntil(timeout: 3) { !tryAgain.exists && (hum.isSelected || (hum.value as? Int) == 1) },
                              "noMatch \(variant.name): Hum toggle did not clear noMatch")
                self.attachWindow(window, "noMatch-hum", variant)
            }
            // Clicking a live answer while humming stops and selects it in the final list.
            run("hum-answers", variant, in: session) { _, window in
                let answer = window.buttons.matching(NSPredicate(format: "label BEGINSWITH %@", "Dancing Queen")).firstMatch
                XCTAssertTrue(answer.waitForExistence(timeout: 5), "hum-answers \(variant.name): no live answer")
                guard answer.exists else { return }
                answer.click()
                XCTAssertTrue(self.element("mf.humAgain", in: window).waitForExistence(timeout: 6),
                              "hum-answers \(variant.name): the final list did not appear")
                _ = self.waitUntil(timeout: 3) { !answer.exists }
                self.attachWindow(window, "hum-answers-chosen", variant)
            }
            // "Not Now" on the speech explanation hums without words.
            run("speechPrePrompt", variant, in: session) { _, window in
                let notNow = self.element("mf.action.skipSpeech", in: window)
                XCTAssertTrue(notNow.waitForExistence(timeout: 3), "speechPrePrompt \(variant.name): no Not Now")
                guard notNow.exists else { return }
                notNow.click()
                let keepGoing = window.staticTexts["Keep going"].firstMatch
                XCTAssertTrue(keepGoing.waitForExistence(timeout: 5),
                              "speechPrePrompt \(variant.name): humming did not start after Not Now")
                XCTAssertTrue(self.waitUntil(timeout: 3) { !notNow.exists },
                              "speechPrePrompt \(variant.name): Not Now remained visible")
                self.attachWindow(window, "speechPrePrompt-notNow", variant)
            }
            // ⌘⇧P pins the whole selection. (Synthetic hover and right clicks don't reach
            // list rows on the runners, so row hover and context menus aren't shot.)
            run("library-selection", variant, in: session) { app, window in
                let pin = self.element("mf.pin", in: window)
                app.typeKey("p", modifierFlags: [.command, .shift])
                XCTAssertTrue(self.waitUntil(timeout: 3) { pin.exists && pin.label == "Unpin" },
                              "library-selection \(variant.name): ⌘⇧P did not pin selection")
                self.attachWindow(window, "library-selection-pinned", variant)
            }
        }
    }

    // MARK: - Running states

    private final class DemoSessionClient {
        let token: String
        let portFile: URL
        let app: XCUIApplication
        private var seq = 0
        private var launched = false
        private var sockFD: Int32 = -1
        private var recvBuffer = Data()
        private(set) var consecutiveTimeouts = 0

        private struct ReadyResponse: Decodable {
            var seq: Int
            var isSettings: Bool
            var timedOut: Bool?
        }

        init() {
            token = UUID().uuidString
            portFile = URL(fileURLWithPath: "/tmp/mf-demo-port-\(token)")
            app = XCUIApplication()
            app.launchArguments = [
                "-MFDemoToken", token,
                "-MFReduceMotion", "YES",
                "-MFDemoFast", "YES",
                "-ApplePersistenceIgnoreState", "YES",
            ]
        }

        func ensureConnected() -> Bool {
            if sockFD >= 0 { return true }
            if !launched {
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

        func switchTo(_ state: String, _ variant: Variant) -> Bool {
            guard ensureConnected() else { return false }
            seq += 1
            let payload: [String: Any] = [
                "seq": seq,
                "state": state,
                "width": variant.width,
                "height": variant.height,
                "dark": variant.dark,
                "inspector": variant.inspector,
            ]
            guard var data = try? JSONSerialization.data(withJSONObject: payload) else { return false }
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
                return false
            }
            var chunk = [UInt8](repeating: 0, count: 1024)
            while recvBuffer.firstIndex(of: 0x0A) == nil {
                let n = Darwin.read(sockFD, &chunk, chunk.count)
                if n <= 0 {
                    resetSocket()
                    consecutiveTimeouts += 1
                    return false
                }
                recvBuffer.append(contentsOf: chunk[0..<n])
            }
            guard let newline = recvBuffer.firstIndex(of: 0x0A) else { return false }
            let line = recvBuffer.prefix(upTo: newline)
            recvBuffer.removeSubrange(...newline)
            guard let response = try? JSONDecoder().decode(ReadyResponse.self, from: line),
                response.seq == seq, response.timedOut != true
            else {
                consecutiveTimeouts += 1
                return false
            }
            consecutiveTimeouts = 0
            return true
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

    private func run(_ state: String, _ variant: Variant, in session: DemoSessionClient, _ body: (XCUIApplication, XCUIElement) -> Void) {
        guard session.switchTo(state, variant) else {
            XCTFail("\(state) \(variant.name): the demo state never became ready")
            return
        }
        guard let window = mainWindow(session.app, state: state) else { return }
        body(session.app, window)
    }

    private func mainWindow(_ app: XCUIApplication, state: String) -> XCUIElement? {
        let windows = app.windows
        if !state.hasPrefix("settings-"), windows.count == 1 {
            return windows.firstMatch
        }
        let window = windows.containing(.any, identifier: "MFDemoReady").firstMatch
        if window.waitForExistence(timeout: 5) { return window }
        let first = windows.firstMatch
        return first.exists ? first : nil
    }

    private func capture(_ state: String, _ variant: Variant, in session: DemoSessionClient) {
        guard session.switchTo(state, variant) else {
            XCTFail("\(state) \(variant.name): the demo state never became ready")
            return
        }
        let app = session.app
        guard let main = mainWindow(app, state: state) else {
            XCTFail("\(state) \(variant.name): no window")
            return
        }
        var window = main
        if state.hasPrefix("settings-") {
            var foundSettings: XCUIElement?
            _ = waitUntil(timeout: 5) {
                foundSettings = app.windows.allElementsBoundByIndex.first(where: {
                    !$0.descendants(matching: .any)["MFDemoReady"].exists
                })
                return foundSettings != nil
            }
            if let settings = foundSettings {
                window = settings
            }
        }
        attachWindow(window, state, variant)
        if !state.hasPrefix("settings-") {
            checkGeometry(main, state: state, variant: variant)
        }
    }

    // MARK: - Attachments

    private func attachWindow(_ window: XCUIElement, _ state: String, _ variant: Variant) {
        let shot = XCTAttachment(screenshot: window.screenshot())
        shot.name = "shot__\(state)__\(variant.name)__"
        shot.lifetime = .keepAlways
        add(shot)
    }

    private func attachScreen(_ state: String, _ variant: Variant) {
        let shot = XCTAttachment(screenshot: XCUIScreen.main.screenshot())
        shot.name = "shot__\(state)__\(variant.name)__"
        shot.lifetime = .keepAlways
        add(shot)
    }

    // MARK: - Geometry

    /// The first element with `identifier` under `root` (SwiftUI may repeat an
    /// identifier on a container's children).
    private func element(_ identifier: String, in root: XCUIElement) -> XCUIElement {
        root.descendants(matching: .any).matching(identifier: identifier).firstMatch
    }

    private func toolbarListen(in window: XCUIElement) -> XCUIElement? {
        let listen = element("mf.listen", in: window.toolbars.firstMatch)
        return listen.exists ? listen : nil
    }

    /// Toolbar controls must not cross a split divider (sidebar, inspector), share one
    /// center line, and Listen must be there unless the idle stage hides it.
    private func checkGeometry(_ window: XCUIElement, state: String, variant: Variant) {
        var violations: [String] = []
        let types: Set<XCUIElement.ElementType> = [
            .button, .menuButton, .popUpButton, .textField, .searchField, .segmentedControl, .radioGroup, .checkBox,
        ]
        var items: [[String: Any]] = []
        let windowFrame: CGRect
        let dividers: [CGRect]
        var listenFrame: CGRect?
        var toggleFrame: CGRect?

        if let snap = try? window.snapshot() {
            windowFrame = snap.frame
            var splitFrames: [CGRect] = []
            var toolbarSnap: XCUIElementSnapshot?
            func walkWindow(_ node: XCUIElementSnapshot) {
                if node.elementType == .splitter, node.frame.height > node.frame.width {
                    splitFrames.append(node.frame)
                }
                if toolbarSnap == nil, node.elementType == .toolbar {
                    toolbarSnap = node
                }
                for child in node.children { walkWindow(child) }
            }
            walkWindow(snap)
            dividers = splitFrames

            if let toolbarSnap {
                func walkToolbar(_ node: XCUIElementSnapshot) {
                    if listenFrame == nil, node.identifier == "mf.listen" {
                        listenFrame = node.frame
                    }
                    if toggleFrame == nil, node.identifier == "mf.inspectorToggle" {
                        toggleFrame = node.frame
                    }
                    if types.contains(node.elementType) {
                        let frame = node.frame
                        if frame.width > 1, frame.height > 1 {
                            let id = node.identifier
                            let label = node.label
                            items.append([
                                "type": String(describing: node.elementType.rawValue), "id": id, "label": label,
                                "x": frame.minX - windowFrame.minX, "y": frame.minY - windowFrame.minY,
                                "w": frame.width, "h": frame.height,
                            ])
                            for divider in dividers {
                                let x = divider.midX
                                if frame.minX + 0.5 < x, x < frame.maxX - 0.5 {
                                    violations.append("\(label.isEmpty ? id : label) crosses the divider at x=\(Int(x - windowFrame.minX))")
                                }
                            }
                        }
                    }
                    for child in node.children { walkToolbar(child) }
                }
                for child in toolbarSnap.children { walkToolbar(child) }
            }
        } else {
            let toolbar = window.toolbars.firstMatch
            windowFrame = window.frame
            dividers = window.splitters.allElementsBoundByIndex.map(\.frame).filter { $0.height > $0.width }
            if toolbar.exists {
                for type in types {
                    for element in toolbar.descendants(matching: type).allElementsBoundByIndex where element.exists {
                        let frame = element.frame
                        guard frame.width > 1, frame.height > 1 else { continue }
                        let id = element.identifier
                        let label = element.label
                        items.append([
                            "type": String(describing: type.rawValue), "id": id, "label": label,
                            "x": frame.minX - windowFrame.minX, "y": frame.minY - windowFrame.minY,
                            "w": frame.width, "h": frame.height,
                        ])
                        for divider in dividers {
                            let x = divider.midX
                            if frame.minX + 0.5 < x, x < frame.maxX - 0.5 {
                                violations.append("\(label.isEmpty ? id : label) crosses the divider at x=\(Int(x - windowFrame.minX))")
                            }
                        }
                    }
                }
                if let listen = toolbarListen(in: window) { listenFrame = listen.frame }
                let toggle = element("mf.inspectorToggle", in: toolbar)
                if toggle.exists { toggleFrame = toggle.frame }
            }
        }

        if !Self.statesWithoutToolbarListen.contains(state) {
            let listen = toolbarListen(in: window)
            if listen == nil || listen?.isHittable == false {
                violations.append("Listen is missing from the toolbar (overflow?)")
            }
        }
        if let listenFrame, let toggleFrame, abs(listenFrame.midY - toggleFrame.midY) > 1 {
            violations.append("Listen and the inspector toggle are not on one line")
        }
        let report: [String: Any] = [
            "state": state, "variant": variant.name, "ok": violations.isEmpty, "violations": violations,
            "window": ["w": windowFrame.width, "h": windowFrame.height],
            "dividers": dividers.map { $0.midX - windowFrame.minX }, "items": items,
        ]
        if let data = try? JSONSerialization.data(withJSONObject: report, options: [.prettyPrinted, .sortedKeys]) {
            let attachment = XCTAttachment(data: data, uniformTypeIdentifier: "public.json")
            attachment.name = "geom__\(state)__\(variant.name)__"
            attachment.lifetime = .keepAlways
            add(attachment)
        }
        for violation in violations {
            XCTFail("\(state) \(variant.name): \(violation)")
        }
    }
}
