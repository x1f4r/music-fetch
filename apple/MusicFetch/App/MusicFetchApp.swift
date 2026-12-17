import SwiftUI

@main
struct MusicFetchApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var delegate
    @State private var app: AppModel
    #if DEBUG
    @State private var demoSession: DemoSessionHost?
    #endif
    @AppStorage(PreferenceKey.showMenuBarExtra) private var showMenuBarExtra = true

    init() {
        Preferences.registerDefaults()
        if RenderHarness.isActive {
            // The offscreen harness: no Dock icon, never active.
            NSApplication.shared.setActivationPolicy(.prohibited)
        } else {
            ProviderPreference.migrate()
        }
        #if DEBUG
        if let host = DemoSessionHost.createIfActive() {
            _demoSession = State(initialValue: host)
            _app = State(initialValue: host.app)
            return
        }
        _demoSession = State(initialValue: nil)
        #endif
        _app = State(initialValue: AppModel())
    }

    private var hideMenuBarExtra: Bool {
        #if DEBUG
        RenderHarness.isActive || DemoSessionHost.isActive
        #else
        RenderHarness.isActive
        #endif
    }

    var body: some Scene {
        Window(Copy.appName, id: "main") {
            #if DEBUG
            if let demoSession {
                DemoRootHostView(session: demoSession)
            } else {
                RootView()
                    .environment(app)
                    .environment(\.locale, app.locale)
            }
            #else
            RootView()
                .environment(app)
                .environment(\.locale, app.locale)
            #endif
        }
        .defaultSize(width: 1180, height: 760)
        .defaultLaunchBehavior(RenderHarness.isActive ? .suppressed : .automatic)
        .restorationBehavior(RenderHarness.isActive ? .disabled : .automatic)
        .commands {
            #if DEBUG
            MusicFetchCommands(baseApp: app, demoSession: demoSession)
            #else
            MusicFetchCommands(app: app)
            #endif
        }

        Settings {
            #if DEBUG
            if let demoSession {
                DemoSettingsHostView(session: demoSession)
            } else {
                SettingsView()
                    .environment(app)
                    .environment(\.locale, app.locale)
            }
            #else
            SettingsView()
                .environment(app)
                .environment(\.locale, app.locale)
            #endif
        }

        MenuBarExtra(isInserted: hideMenuBarExtra ? .constant(false) : $showMenuBarExtra) {
            MenuBarContent()
                .environment(app)
                .environment(\.locale, app.locale)
                .id(app.language)
        } label: {
            Image("contour.mark")
                .accessibilityLabel(Copy.appName)
        }
        .menuBarExtraStyle(.window)
    }
}

#if DEBUG
/// Observes `DemoSessionHost` inside a `View.body` so SwiftUI reliably remounts
/// `RootView` / `SettingsView` whenever the UI test switches demo states.
private struct DemoRootHostView: View {
    var session: DemoSessionHost

    var body: some View {
        // Keep NavigationSplitView and NSToolbar mounted across state switches while
        // swapping in a fresh AppModel via the environment so AppKit doesn't rebuild
        // the split view and replay toolbar insertion animations 72 times.
        RootView()
            .environment(session.app)
            .environment(\.locale, session.app.locale)
    }
}

private struct DemoSettingsHostView: View {
    var session: DemoSessionHost

    var body: some View {
        // Keep SettingsView's TabView identity stable across state switches so macOS
        // preserves the Settings toolbar tab icons and resizes cleanly per pane.
        SettingsView()
            .environment(session.app)
            .environment(\.locale, session.app.locale)
    }
}
#endif
