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

    private var activeApp: AppModel {
        #if DEBUG
        demoSession?.app ?? app
        #else
        app
        #endif
    }

    private var rootGeneration: Int {
        #if DEBUG
        demoSession?.generation ?? 0
        #else
        0
        #endif
    }

    var body: some Scene {
        Window(Copy.appName, id: "main") {
            RootView()
                .environment(activeApp)
                .environment(\.locale, activeApp.locale)
                .id(rootGeneration)
        }
        .defaultSize(width: 1180, height: 760)
        .defaultLaunchBehavior(RenderHarness.isActive ? .suppressed : .automatic)
        .restorationBehavior(RenderHarness.isActive ? .disabled : .automatic)
        .commands { MusicFetchCommands(app: activeApp) }

        Settings {
            SettingsView()
                .environment(activeApp)
                .environment(\.locale, activeApp.locale)
                .id(rootGeneration)
        }

        MenuBarExtra(isInserted: RenderHarness.isActive ? .constant(false) : $showMenuBarExtra) {
            MenuBarContent()
                .environment(activeApp)
                .environment(\.locale, activeApp.locale)
                .id(activeApp.language)
        } label: {
            Image("contour.mark")
                .accessibilityLabel(Copy.appName)
        }
        .menuBarExtraStyle(.window)
    }
}
